import argparse
import csv
import sys
from pathlib import Path

import psycopg

from . import store


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("migrate", "stdio", "http"):
        commands.add_parser(action)
    commands.add_parser("ingest").add_argument("dataset")
    args = parser.parse_args()
    if args.action == "migrate":
        with store.connect(write=True) as conn:
            conn.autocommit = True
            conn.execute(Path(__file__).with_name("schema.sql").read_text())
    elif args.action == "ingest":
        raw = sys.stdin.buffer.read(store.MAX_BYTES + 1)
        with store.connect(write=True) as conn:
            info = store.replace(conn, args.dataset, raw)
        print(info.model_dump_json())
    else:
        from .server import serve

        serve(args.action == "http")


if __name__ == "__main__":
    try:
        main()
    except (csv.Error, ValueError, psycopg.Error, KeyError) as exc:
        sys.exit(
            f"{type(exc).__name__}: check configuration, database and input limits"
        )
