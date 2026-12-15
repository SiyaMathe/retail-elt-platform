"""Command line: ``retail-elt <command>``."""

from __future__ import annotations

import argparse
import json
import logging
import sys

from sqlalchemy import create_engine

from retail_elt import TABLES, source_db
from retail_elt.config import Settings
from retail_elt.pipeline import run_all
from retail_elt.warehouse import Warehouse


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="retail-elt", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("seed-source", help="create and seed the source database (drops existing)")
    sim = sub.add_parser("simulate-changes", help="apply a batch of OLTP changes to the source")
    sim.add_argument(
        "--bad-row",
        action="store_true",
        help="also insert a row that breaks the customers contract",
    )
    sim.add_argument("--seed", type=int, default=None)
    run = sub.add_parser("run", help="incrementally load source tables into the warehouse")
    run.add_argument(
        "--table",
        choices=TABLES,
        action="append",
        help="load only this table (repeatable); default: all",
    )
    run.add_argument(
        "--source",
        metavar="URL",
        help="override SOURCE_DB_URL, e.g. csv://drops/2026-12-12 for a folder of CSV files",
    )
    run.add_argument(
        "--dry-run",
        action="store_true",
        help="extract and validate into an in-memory sink; the warehouse is not touched",
    )
    sub.add_parser("watermarks", help="show the stored watermark per table")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = Settings.from_env()

    if args.command == "seed-source":
        engine = create_engine(settings.source_db_url)
        source_db.drop_schema(engine)
        print(json.dumps(source_db.seed(engine), indent=2))
    elif args.command == "simulate-changes":
        engine = create_engine(settings.source_db_url)
        print(
            json.dumps(
                source_db.simulate_changes(engine, rng_seed=args.seed, bad_row=args.bad_row),
                indent=2,
            )
        )
    elif args.command == "run":
        results = run_all(
            settings,
            tuple(args.table) if args.table else TABLES,
            source_url=args.source,
            sink="memory" if args.dry_run else None,
        )
        print(json.dumps([r.as_dict() for r in results], indent=2))
    elif args.command == "watermarks":
        with Warehouse(settings.warehouse_path) as wh:
            for table, wm in wh.watermarks():
                print(f"{table:<12} {wm.isoformat()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
