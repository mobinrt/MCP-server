"""One authoritative snapshot per dataset. No external index or background jobs."""

import csv
import hashlib
import io
import re
import unicodedata
from typing import Annotated

import psycopg
from psycopg.types.json import Jsonb
from pydantic import BaseModel, Field, TypeAdapter

Dataset = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_-]{0,47}$")]
dataset_name = TypeAdapter(Dataset)
MAX_BYTES = 8 * 1024 * 1024
MAX_ROWS = 10000


class Metadata(BaseModel):
    name: str
    revision: str
    records: int
    headers: list[str]


class Hit(BaseModel):
    external_id: str
    fields: dict[str, str]
    score: float


class Results(BaseModel):
    dataset: str
    revision: str
    hits: list[Hit]


def tokens(text: str) -> list[str]:
    normalized = (
        unicodedata.normalize("NFKC", text)
        .casefold()
        .translate(str.maketrans("يك٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹", "یک01234567890123456789"))
    )
    return re.findall(
        r"[^\W_]+", "".join(c for c in normalized if unicodedata.category(c) != "Mn")
    )


def parse(raw: bytes) -> tuple[list[str], dict[str, tuple[dict[str, str], str]]]:
    if len(raw) > MAX_BYTES or b"\x00" in raw:
        raise ValueError("invalid or oversized snapshot")
    reader = csv.reader(io.StringIO(raw.decode("utf-8-sig"), newline=""), strict=True)
    headers = [h.strip() for h in next(reader, [])]
    if not (
        2 <= len(headers) <= 32
        and len(set(headers)) == len(headers)
        and "external_id" in headers
        and all(0 < len(h) <= 64 for h in headers)
    ):
        raise ValueError("require 2–32 unique named columns including external_id")
    rows = {}
    for i, row in enumerate(reader, 1):
        if i > MAX_ROWS or len(row) != len(headers) or sum(map(len, row)) > 4096:
            raise ValueError(f"invalid shape or limit at record {i}")
        fields = dict(zip(headers, row, strict=True))
        key = fields.pop("external_id").strip()
        terms = tokens(" ".join(fields.values()))
        if (
            not key
            or len(key) > 128
            or key in rows
            or not terms
            or max(map(len, terms)) > 256
        ):
            raise ValueError(f"invalid ID, duplicate or unsearchable record {i}")
        rows[key] = (fields, " ".join(tokens(key) + terms))
    if not rows:
        raise ValueError("refusing empty replacement")
    return headers, rows


def connect(*, write: bool = False) -> psycopg.Connection:
    return psycopg.connect(
        connect_timeout=4,
        options="-c lock_timeout=5000 -c statement_timeout=15000 -c idle_in_transaction_session_timeout=30000 -c default_transaction_read_only="
        + ("off" if write else "on"),
    )


def replace(conn: psycopg.Connection, name: str, raw: bytes) -> Metadata:
    """Caller owns the outer commit. Lock covers comparison through publication."""
    dataset_name.validate_python(name)
    headers, rows = parse(raw)
    revision = hashlib.sha256(raw).hexdigest()
    info = Metadata(name=name, revision=revision, records=len(rows), headers=headers)
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (name,))
        old = conn.execute(
            "SELECT revision FROM evidence_v1.datasets WHERE name=%s", (name,)
        ).fetchone()
        if old and old[0] == revision:
            return info
        conn.execute(
            """INSERT INTO evidence_v1.datasets VALUES (%s,%s,%s,%s)
          ON CONFLICT(name) DO UPDATE SET revision=excluded.revision,
          records=excluded.records, headers=excluded.headers""",
            (name, revision, len(rows), headers),
        )
        conn.execute("DELETE FROM evidence_v1.documents WHERE dataset=%s", (name,))
        with conn.cursor().copy(
            "COPY evidence_v1.documents(dataset,external_id,fields,terms) FROM STDIN"
        ) as copy:
            for key, (fields, terms) in rows.items():
                copy.write_row((name, key, Jsonb(fields), terms))
    return info


def ready() -> None:
    with connect() as conn:
        conn.execute("""SELECT d.revision, r.fields, r.search
            FROM evidence_v1.datasets d JOIN evidence_v1.documents r
            ON r.dataset=d.name LIMIT 0""")


def catalog(scope: tuple[str, ...]) -> list[Metadata]:
    with connect() as conn:
        return [
            Metadata(name=n, revision=r, records=c, headers=h)
            for n, r, c, h in conn.execute(
                "SELECT name,revision,records,headers FROM evidence_v1.datasets WHERE name=ANY(%s) ORDER BY name",
                (list(scope),),
            )
        ]


def search(scope: tuple[str, ...], name: str, query: str, limit: int) -> Results:
    words = list(dict.fromkeys(tokens(query)))
    if not words or len(words) > 32 or len(query) > 256 or not 1 <= limit <= 10:
        raise ValueError("invalid search bounds")
    if name not in scope:
        raise LookupError
    # A single statement keeps revision and hits in the same MVCC snapshot.
    with connect() as conn:
        rows = conn.execute(
            """
          WITH q AS (SELECT to_tsquery('simple', %s) AS expr)
          SELECT d.revision,h.external_id,h.fields,h.score
          FROM evidence_v1.datasets d CROSS JOIN q
          LEFT JOIN LATERAL (
            SELECT external_id,fields,ts_rank(search,q.expr,32)
               + (external_id=%s)::int AS score
            FROM evidence_v1.documents
            WHERE dataset=d.name AND search @@ q.expr
            ORDER BY score DESC,external_id COLLATE "C" LIMIT %s
          ) h ON true WHERE d.name=%s
        """,
            (" | ".join(words), query.strip(), limit, name),
        ).fetchall()
    if not rows:
        raise LookupError
    return Results(
        dataset=name,
        revision=rows[0][0],
        hits=[
            Hit(external_id=k, fields=f, score=s)
            for _, k, f, s in rows
            if k is not None
        ],
    )
