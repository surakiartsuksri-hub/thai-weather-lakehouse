"""Run the Thai weather pipeline with python -m thai_weather."""

import argparse
import sys
from datetime import date
from http.client import HTTPException
from pathlib import Path

from .bronze import SAMPLE_DAY, ingest
from .source import CITIES


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m thai_weather")
    commands = parser.add_subparsers(dest="command", required=True)
    load = commands.add_parser("ingest", help="load one local day into bronze")
    source = load.add_mutually_exclusive_group(required=True)
    source.add_argument("--date", type=date.fromisoformat, metavar="YYYY-MM-DD")
    source.add_argument("--sample", action="store_true", help=f"replay {SAMPLE_DAY} offline")
    silver = commands.add_parser("silver", help="convert a Bronze day to hourly Parquet")
    silver.add_argument("--date", type=date.fromisoformat, required=True, metavar="YYYY-MM-DD")
    for command in (load, silver):
        command.add_argument("--city", choices=CITIES, help="default: all cities")
        command.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args(argv)

    errors = (OSError, ValueError, HTTPException)
    if args.command == "silver":
        # Raw ingestion still works on a standard Python installation.
        try:
            import duckdb
        except ModuleNotFoundError:
            parser.error("Silver requires DuckDB. Run python -m pip install -r requirements.txt")
        from .silver import build_hourly

        errors += (duckdb.Error,)

    day = args.date or SAMPLE_DAY
    cities = [args.city] if args.city else list(CITIES)
    failures = 0
    for city in cities:
        try:
            if args.command == "silver":
                path = build_hourly(args.data_dir, city, day)
                print(f"{day}  {city:<12}  24 rows  {path}")
            else:
                result = ingest(args.data_dir, city, day, sample=args.sample)
                print(f"{day}  {city:<12}  {result:<7}  24 hours")
        except errors as exc:
            failures += 1
            print(f"{day}  {city}  failed: {exc}", file=sys.stderr)
    return int(failures > 0)


if __name__ == "__main__":
    raise SystemExit(main())
