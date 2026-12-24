"""One authoritative snapshot per dataset. No external index or background jobs."""

import os
import re
import unicodedata
from typing import Annotated, Literal

import psycopg
from psycopg.rows import class_row
from pydantic import BaseModel, Field, TypeAdapter

from . import embeddings

Dataset = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_-]{0,47}$")]
dataset_name = TypeAdapter(Dataset)


class Metadata(BaseModel):
    name: str
    revision: str
    records: int
    headers: list[str]
    generation: int
    identity_column: str | None
    encoder: str | None
    published: bool
    archived: bool = False
    source_kind: str = "csv"


class Hit(BaseModel):
    external_id: str
    fields: dict[str, str]
    score: float


class Results(BaseModel):
    dataset: str
    revision: str
    hits: list[Hit]
    method: str = "lexical"


def tokens(text: str) -> list[str]:
    normalized = (
        unicodedata.normalize("NFKC", text)
        .casefold()
        .translate(str.maketrans("يك٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹", "یک01234567890123456789"))
    )
    return re.findall(
        r"[^\W_]+", "".join(c for c in normalized if unicodedata.category(c) != "Mn")
    )


class Filter(BaseModel, extra="forbid"):
    column: str = Field(min_length=1, max_length=128)
    op: Literal["eq", "gt", "lt", "gte", "lte"] = "eq"
    value: str = Field(max_length=256)


Filters = Annotated[list[Filter], Field(max_length=8)]
Method = Literal["auto", "lexical", "dense", "hybrid"]
Operation = Literal["count", "sum", "avg", "min", "max"]


class Bucket(BaseModel):
    group: str | None
    value: str | None
    rows: int
    numeric_rows: int


class Summary(BaseModel):
    dataset: str
    revision: str
    buckets: list[Bucket]
    truncated: bool


def credentials(write=False, admin=False):
    params = {}
    if not admin and os.getenv("EVIDENCE_WRITER_PASSWORD") and write:
        params = dict(
            user="evidence_writer", password=os.environ["EVIDENCE_WRITER_PASSWORD"]
        )
    elif not admin and not write and os.getenv("EVIDENCE_READER_PASSWORD"):
        params = dict(
            user="evidence_reader", password=os.environ["EVIDENCE_READER_PASSWORD"]
        )
    return params


def connect(*, write=False, admin=False):
    return psycopg.connect(
        **credentials(write, admin),
        connect_timeout=4,
        options="-c lock_timeout=5000 -c statement_timeout=30000 -c idle_in_transaction_session_timeout=90000 -c default_transaction_read_only="
        + ("off" if write or admin else "on"),
    )


def ready():
    embeddings.check_configuration()
    with connect() as conn:
        conn.execute("""SELECT d.generation,r.search,r.embedding FROM evidence_v1.datasets d
            JOIN evidence_v1.documents r ON r.dataset=d.name LIMIT 0""")


def catalog(*, manage=False, name=None) -> list[Metadata]:
    with (
        connect(write=manage) as conn,
        conn.cursor(row_factory=class_row(Metadata)) as cursor,
    ):
        result = cursor.execute(
            """SELECT name,revision,records,headers,generation,identity_column,encoder,published,archived,source_kind
             FROM evidence_v1.datasets WHERE (%s OR (published AND NOT archived))
             AND (%s::text IS NULL OR name=%s) ORDER BY name""",
            (manage, name, name),
        )
        return result.fetchall()


def metadata(name):
    if not (items := catalog(name=name)):
        raise LookupError
    return items[0]


def _field(meta, col, args):
    if col == "external_id":
        return "external_id"
    if col not in meta.headers:
        raise ValueError("Unknown column")
    args.append(col)
    return "(fields->>%s)"


def _number(expr):
    return f"(CASE WHEN {expr} ~ '^[+-]?[0-9]{{1,32}}([.][0-9]{{1,12}})?$' THEN {expr}::numeric END)"


def _where(meta, filters):
    args = [meta.name, meta.generation]
    condition = "dataset=%s AND EXISTS (SELECT FROM evidence_v1.datasets d WHERE d.name=dataset AND generation=%s AND published AND NOT archived)"
    operators = {"gt": ">", "gte": ">=", "lt": "<", "lte": "<="}
    for item in filters or []:
        field = _field(meta, item.column, args)
        if item.op == "eq":
            condition += f" AND {field}=%s"
        else:
            if not re.fullmatch(r"[+-]?[0-9]{1,32}(?:[.][0-9]{1,12})?", item.value):
                raise ValueError("Numeric comparison required")
            if field != "external_id":
                args.append(item.column)
            condition += f" AND {_number(field)} {operators[item.op]} %s::numeric"
        args.append(item.value)
    return condition, args


def aggregate(
    name: str,
    operation: Operation,
    column: str | None = None,
    group_by: str | None = None,
    filters: Filters | None = None,
) -> Summary:
    meta = metadata(name)
    if operation not in {"count", "sum", "min", "max", "avg"} or (
        operation != "count" and not column
    ):
        raise ValueError("Invalid metric")
    group_args = []
    group = _field(meta, group_by, group_args) if group_by else "NULL::text"
    measure = _field(meta, column, group_args) if column else "NULL::text"
    where, args = _where(meta, filters)
    metric = "count(*)" if operation == "count" else f"{operation}(n)"
    grouping = "GROUP BY g ORDER BY count(*) DESC,g" if group_by else ""
    with connect() as conn:
        rows = conn.execute(
            f"""WITH base AS (SELECT {group} g,{measure} v FROM evidence_v1.documents WHERE {where}),
            numbers AS (SELECT g,{_number("v")} n FROM base)
            SELECT {"g" if group_by else "NULL"},{metric}::text,count(*),count(n) FROM numbers {grouping} LIMIT 51""",
            group_args + args,
        ).fetchall()
    return Summary(
        dataset=name,
        revision=meta.revision,
        truncated=len(rows) > 50,
        buckets=[
            Bucket(group=g, value=v, rows=r, numeric_rows=n) for g, v, r, n in rows[:50]
        ],
    )


def search(
    name: str,
    query: str,
    limit: int,
    method: Method = "auto",
    filters: Filters | None = None,
) -> Results:
    words = list(dict.fromkeys(tokens(query)))
    if (
        len(words) > 32
        or len(query) > 256
        or not 1 <= limit <= 10
        or (not words and not filters)
    ):
        raise ValueError("Invalid query")
    meta = metadata(name)
    if method == "auto":
        method = "hybrid" if meta.encoder else "lexical"
    if not words:
        method = "lexical"
    if method not in ("lexical", "dense", "hybrid"):
        raise ValueError("Unknown method")
    vector = None
    floor = 0.0
    if method != "lexical":
        if not meta.encoder or meta.encoder != embeddings.fingerprint():
            raise ValueError("Index and query encoder differ")
        vector = embeddings.embed([query], query=True)[0]
        floor = float(
            os.getenv("MIN_COSINE")
            or ("0.82" if meta.encoder.startswith("e5:") else "0.45")
        )
    where, args = _where(meta, filters)
    # Exact pgvector scan over the authorized filter. No ANN post-filter loss.
    with connect() as conn:
        rows = conn.execute(
            f"""
        WITH q AS (SELECT to_tsquery('simple',nullif(%s,'')) expr, %s::vector vec,%s::text needle),
        candidates AS NOT MATERIALIZED (SELECT * FROM evidence_v1.documents WHERE {where}),
        lex AS (
           SELECT external_id,ts_rank(search,expr,32) rank_score
           FROM candidates,q WHERE %s AND (expr IS NULL OR search @@ expr OR external_id=needle)
           ORDER BY (external_id=needle) DESC,rank_score DESC,external_id LIMIT 50),
        sem AS (
           SELECT external_id,1-(embedding <=> vec) similarity
           FROM candidates,q WHERE vec IS NOT NULL AND embedding IS NOT NULL
           ORDER BY embedding <=> vec,external_id LIMIT 50),
        ranks AS (
           SELECT external_id, row_number() OVER (ORDER BY (external_id=needle) DESC,rank_score DESC,external_id) pos FROM lex,q
           UNION ALL SELECT external_id,row_number() OVER (ORDER BY similarity DESC,external_id) FROM sem WHERE similarity>=%s),
        fused AS (SELECT external_id,sum(1.0/(60+pos)) score FROM ranks GROUP BY external_id)
        SELECT c.external_id,c.fields,f.score FROM fused f JOIN candidates c USING(external_id),q
        ORDER BY (c.external_id=needle) DESC,score DESC,c.external_id LIMIT %s
        """,
            (
                " | ".join(words),
                vector,
                query.strip(),
                *args,
                method != "dense",
                floor,
                limit,
            ),
        ).fetchall()
    return Results(
        dataset=name,
        revision=meta.revision,
        method=method,
        hits=[Hit(external_id=k, fields=f, score=s) for k, f, s in rows],
    )
