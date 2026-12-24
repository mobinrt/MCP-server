import argparse
import csv
import sys

import psycopg

from . import ingest, store
from .migrate import migrate


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("stdio", "http"):
        commands.add_parser(action)
    commands.add_parser("migrate").add_argument(
        "--target", type=int, choices=[1, 2], default=2
    )
    for action in ("ingest", "publish", "revoke", "archive"):
        p = commands.add_parser(action)
        p.add_argument("dataset")
        p.add_argument("--expected", type=int, default=0, required=action != "ingest")
        if action == "ingest":
            p.add_argument(
                "--mode", choices=["replace", "upsert", "delete"], default="replace"
            )
            p.add_argument("--key")
            p.add_argument("--private", action="store_true")
    commands.add_parser("catalog")
    tool = commands.add_parser("tool")
    tool.add_argument("name", choices=["weather", "local_time"])
    tool.add_argument("audience", choices=["reader", "privileged", "remove"])
    tool.add_argument("--units", choices=["celsius", "fahrenheit"], default="celsius")
    args = parser.parse_args()
    if args.action == "migrate":
        with store.connect(admin=True) as conn:
            migrate(conn, args.target)
    elif args.action in ("stdio", "http"):
        from .server import serve

        serve(args.action == "http")
    elif args.action == "catalog":
        for meta in store.catalog(manage=True):
            print(meta.model_dump_json())
    else:
        with store.connect(write=True) as conn:
            if args.action == "ingest":
                info = ingest.publish(
                    conn,
                    args.dataset,
                    sys.stdin.buffer,
                    expected=args.expected,
                    mode=args.mode,
                    key=args.key,
                    publish_new=not args.private,
                )
                result = info.model_dump_json()
            elif args.action == "tool":
                from .tools import configure

                configure(conn, args.name, args.audience, args.units)
                result = "Updated registry"
            else:
                result = ingest.change(conn, args.dataset, args.expected, args.action)
        print(result)


if __name__ == "__main__":
    try:
        main()
    except ingest.Conflict as exc:
        sys.exit(str(exc))
    except (csv.Error, ValueError, psycopg.Error, KeyError, RuntimeError) as exc:
        sys.exit(
            f"{type(exc).__name__}: check input, generation, permissions, encoder and database"
        )
