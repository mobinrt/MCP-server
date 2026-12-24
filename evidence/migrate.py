from pathlib import Path

import psycopg

SQL = Path(__file__).with_name("migrations")


def migrate(conn: psycopg.Connection, target: int = 2):
    if target not in (1, 2):
        raise ValueError("supported versions: 1 and 2")
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(981541812)")
        if not conn.execute("SELECT to_regclass('evidence_v1.datasets')").fetchone()[0]:
            conn.execute(
                (SQL / "001.sql")
                .read_text()
                .strip()
                .removeprefix("BEGIN;")
                .removesuffix("COMMIT;")
            )
        installed = conn.execute(
            "SELECT to_regclass('evidence_v1.schema_version')"
        ).fetchone()[0]
        if installed and conn.execute(
            "SELECT version FROM evidence_v1.schema_version"
        ).fetchone() != (2,):
            raise ValueError("unknown schema")
        if target == 2 and not installed:
            conn.execute((SQL / "002.sql").read_text())
        if target == 1 and installed:
            conn.execute((SQL / "002.down.sql").read_text())
