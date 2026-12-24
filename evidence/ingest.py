"""Bounded CSV snapshots and keyed patches, published by compare-and-swap."""

import hashlib
import itertools
import json
import os
import tempfile
from typing import BinaryIO, Literal

import psycopg
from psycopg.rows import namedtuple_row
from psycopg.types.json import Jsonb

from . import embeddings
from .sources import CSV, Records, Source
from .store import Metadata, dataset_name, tokens

Mode = Literal["replace", "upsert", "delete"]
CSV_ADAPTER = CSV()
MAX_BYTES = int(os.getenv("CSV_MAX_BYTES", 128 * 1024 * 1024))
MAX_ROWS = int(os.getenv("CSV_MAX_ROWS", 250000))


class Conflict(ValueError):
    pass


def normalized(source: Records, mode: Mode, key: str | None):
    headers = source.columns
    if (
        not headers
        or len(headers) > 128
        or len(set(headers)) != len(headers)
        or not all(0 < len(h) <= 128 for h in headers)
    ):
        raise ValueError("Invalid headers")
    key = key or ("external_id" if "external_id" in headers else None)
    if key and key not in headers or mode != "replace" and not key:
        raise ValueError("Missing identity column")
    if mode == "delete" and headers != [key]:
        raise ValueError("Deletion requires a single key column")

    def rows():
        for i, item in enumerate(source.rows, 1):
            row = list(item.values())
            if (
                i > MAX_ROWS
                or len(row) != len(headers)
                or sum(map(len, row)) > 8192
                or any("\0" in x for x in row)
            ):
                raise ValueError(f"Invalid record or limit at row {i}")
            if item.keys() != set(headers):
                raise ValueError("Record schema mismatch")
            fields = {h: item[h] for h in headers}
            if key:
                rid = fields[key].strip()
                if key == "external_id":
                    fields.pop(key)
            else:
                rid = hashlib.sha256(
                    json.dumps(fields, sort_keys=True).encode()
                ).hexdigest()
            if not 0 < len(rid) <= 256:
                raise ValueError(f"Invalid identity at row {i}")
            text = " | ".join(
                v for h, v in fields.items() if h != key and any(c.isalpha() for c in v)
            ) or " ".join(fields.values())
            words = tokens(" ".join(fields.values()))
            if mode != "delete" and (not words or max(map(len, words)) > 256):
                raise ValueError(f"Empty or invalid data at row {i}")
            yield rid, fields, " ".join((tokens(rid) if key else []) + words), text

    return headers, key, rows()


def _current(conn, name):
    with conn.cursor(row_factory=namedtuple_row) as cursor:
        return cursor.execute(
            """SELECT generation,revision,identity_column,headers,encoder,last_operation,records,archived,published,source_kind
     FROM evidence_v1.datasets WHERE name=%s""",
            (name,),
        ).fetchone()


def _lock(conn, name):
    conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (name,))


def publish(
    conn: psycopg.Connection,
    name: str,
    source: BinaryIO,
    *,
    expected: int = 0,
    key: str | None = None,
    mode: Mode = "replace",
    publish_new: bool = True,
    adapter: Source = CSV_ADAPTER,
) -> Metadata:
    dataset_name.validate_python(name)
    if mode not in ("replace", "upsert", "delete") or expected < 0:
        raise ValueError("Invalid operation")
    sha = hashlib.sha256()
    with tempfile.TemporaryFile() as spool:
        while chunk := source.read(65536):
            if spool.tell() + len(chunk) > MAX_BYTES:
                raise ValueError("CSV byte limit exceeded")
            sha.update(chunk)
            spool.write(chunk)
        spool.seek(0)
        headers, key, rows = normalized(adapter.read(spool), mode, key)
        encoder = embeddings.fingerprint()
        operation = hashlib.sha256(
            json.dumps(
                [expected, mode, key, encoder, adapter.name, sha.hexdigest()]
            ).encode()
        ).hexdigest()
        with conn.transaction():
            old = _current(conn, name)
            if (
                old
                and old.source_kind == adapter.name
                and not old.archived
                and (
                    old.last_operation == operation
                    or (
                        mode == "replace"
                        and (old.revision, old.identity_column, old.encoder)
                        == (sha.hexdigest(), key, encoder)
                    )
                )
            ):
                return Metadata(
                    name=name,
                    generation=old.generation,
                    revision=old.revision,
                    records=old.records,
                    headers=old.headers,
                    source_kind=adapter.name,
                    published=old.published,
                    identity_column=old.identity_column,
                    encoder=old.encoder,
                )
            if (old.generation if old else 0) != expected:
                raise Conflict("Refresh the dataset generation")
            if mode != "replace" and (
                not old
                or old.archived
                or old.source_kind != adapter.name
                or old.identity_column != key
                or (
                    mode == "upsert"
                    and (old.headers != headers or old.encoder != encoder)
                )
            ):
                raise Conflict("Patch requires matching key, columns and encoder")
            conn.execute(
                "CREATE TEMP TABLE pending(id text PRIMARY KEY,fields jsonb,terms text,embedding vector) ON COMMIT DROP"
            )
            for batch in itertools.batched(rows, 32):
                vectors = (
                    embeddings.embed([r[3] for r in batch])
                    if encoder and mode != "delete"
                    else [None] * len(batch)
                )
                with conn.cursor().copy("COPY pending FROM STDIN") as copy:
                    for (rid, fields, terms, _), v in zip(batch, vectors, strict=True):
                        copy.write_row((rid, Jsonb(fields), terms, v))
            if not conn.execute("SELECT EXISTS(SELECT FROM pending)").fetchone()[0]:
                raise ValueError("Empty input")
            _lock(conn, name)
            if _current(conn, name) != old:
                raise Conflict("Concurrent modification")
            if mode != "replace":
                headers, encoder = old.headers, old.encoder
            revision = (
                sha.hexdigest()
                if mode == "replace"
                else hashlib.sha256((old.revision + operation).encode()).hexdigest()
            )
            visible = old.published if old and not old.archived else publish_new
            conn.execute(
                """INSERT INTO evidence_v1.datasets
             (name,revision,headers,records,generation,identity_column,encoder,last_operation,published,source_kind)
             VALUES (%s,%s,%s,1,%s,%s,%s,%s,%s,%s)
             ON CONFLICT(name) DO UPDATE SET revision=excluded.revision,headers=excluded.headers,
             generation=excluded.generation,identity_column=excluded.identity_column,encoder=excluded.encoder,
             last_operation=excluded.last_operation,published=excluded.published,archived=false,source_kind=excluded.source_kind""",
                (
                    name,
                    revision,
                    headers,
                    expected + 1,
                    key,
                    encoder,
                    operation,
                    visible,
                    adapter.name,
                ),
            )
            if mode == "replace":
                conn.execute(
                    "DELETE FROM evidence_v1.documents WHERE dataset=%s AND NOT EXISTS(SELECT FROM pending WHERE id=external_id)",
                    (name,),
                )
            if mode == "delete":
                conn.execute(
                    "DELETE FROM evidence_v1.documents USING pending WHERE dataset=%s AND external_id=id",
                    (name,),
                )
            else:
                conn.execute(
                    """INSERT INTO evidence_v1.documents(dataset,external_id,fields,terms,embedding)
                    SELECT %s,id,fields,terms,embedding FROM pending
                    ON CONFLICT(dataset,external_id) DO UPDATE SET fields=excluded.fields,terms=excluded.terms,embedding=excluded.embedding""",
                    (name,),
                )
            count, lo, hi = conn.execute(
                "SELECT count(*),min(vector_dims(embedding)),max(vector_dims(embedding)) FROM evidence_v1.documents WHERE dataset=%s",
                (name,),
            ).fetchone()
            if not 0 < count <= MAX_ROWS or lo != hi:
                raise ValueError("Invalid dataset size or mixed dimensions")
            conn.execute(
                "UPDATE evidence_v1.datasets SET records=%s WHERE name=%s",
                (count, name),
            )
            conn.execute("DROP TABLE pg_temp.pending")
            return Metadata(
                name=name,
                generation=expected + 1,
                revision=revision,
                records=count,
                headers=headers,
                identity_column=key,
                encoder=encoder,
                published=visible,
                source_kind=adapter.name,
            )


def change(conn, name, expected, action):
    dataset_name.validate_python(name)
    if action not in ("publish", "revoke", "archive"):
        raise ValueError("Invalid action")
    with conn.transaction():
        _lock(conn, name)
        changed = conn.execute(
            """UPDATE evidence_v1.datasets SET generation=generation+1,
        published=%s,archived=%s,last_operation=NULL WHERE name=%s AND generation=%s AND NOT archived RETURNING generation""",
            (action == "publish", action == "archive", name, expected),
        ).fetchone()
        if not changed:
            raise Conflict("Refresh the dataset generation")
        return changed[0]
