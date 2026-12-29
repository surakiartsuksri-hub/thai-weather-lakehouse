"""Run the Thai weather pipeline with python -m thai_weather."""

import argparse
import sys
from datetime import date
from http.client import HTTPException
from pathlib import Path

from .backfill import MAX_DAYS, backfill_days, run_backfill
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
    backfill = commands.add_parser(
        "backfill",
        help="load a date range into Bronze and Silver",
        description=f"Backfill up to {MAX_DAYS} days in Asia/Bangkok, including both dates.",
    )
    for flag in ("--start", "--end"):
        backfill.add_argument(flag, type=date.fromisoformat, required=True, metavar="YYYY-MM-DD")
    backfill.add_argument("--dry-run", action="store_true", help="plan without requests or writes")
    audit = commands.add_parser(
        "audit",
        help="check Bronze and Silver offline",
        description="Inspect one --date or an inclusive --start and --end range in Asia/Bangkok.",
    )
    run = commands.add_parser(
        "run",
        help="ingest, transform, audit and publish with a JSON run log",
        description=f"Replay the sample or process up to {MAX_DAYS} local dates, inclusive.",
    )
    for command in (audit, run):
        period = command.add_mutually_exclusive_group(required=True)
        period.add_argument("--date", type=date.fromisoformat, metavar="YYYY-MM-DD")
        period.add_argument("--start", type=date.fromisoformat, metavar="YYYY-MM-DD")
        if command is run:
            period.add_argument("--sample", action="store_true", help=f"replay {SAMPLE_DAY} offline")
        command.add_argument("--end", type=date.fromisoformat, metavar="YYYY-MM-DD")
    gold = commands.add_parser(
        "gold",
        help="build daily and rolling seven-day views and preview city metrics",
        description="Build Gold views from all Silver files. City and date filter the preview.",
    )
    gold.add_argument(
        "--weekly",
        action="store_true",
        help="show seven-day metrics and city ranks for windows ending on each selected date",
    )
    gold.add_argument("--date", type=date.fromisoformat, metavar="YYYY-MM-DD")
    refresh = commands.add_parser(
        "refresh",
        help="update daily and weekly snapshots from local Bronze and Silver partitions",
    )
    refresh.add_argument("--full", action="store_true", help="rebuild the entire snapshot")
    refresh.add_argument("--data-dir", type=Path, default=Path("data"))
    report = commands.add_parser(
        "report", help="export a standalone HTML comparison from the last published snapshot"
    )
    report.add_argument(
        "--date", type=date.fromisoformat, metavar="YYYY-MM-DD",
        help="local end date (default: latest published day)",
    )
    report.add_argument("--data-dir", type=Path, default=Path("data"))
    for command in (load, silver, backfill, audit, gold, run):
        command.add_argument("--city", choices=CITIES, help="default: all cities")
        command.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args(argv)
    if args.command == "report":
        try:
            from .report import run_report
        except ModuleNotFoundError:
            parser.error("Reports require DuckDB. Run python -m pip install -r requirements.txt")
        return run_report(args.data_dir, args.date)

    if args.command == "refresh":
        try:
            from .refresh import run_refresh
        except ModuleNotFoundError:
            parser.error("Refresh requires DuckDB. Run python -m pip install -r requirements.txt")
        return run_refresh(args.data_dir, full=args.full)

    cities = [args.city] if args.city else list(CITIES)
    if args.command == "gold":
        try:
            from .gold import run_gold
        except ModuleNotFoundError:
            parser.error("Gold requires DuckDB. Run python -m pip install -r requirements.txt")
        return run_gold(args.data_dir, args.city, args.date, weekly=args.weekly)

    if args.command in ("audit", "run"):
        if (args.start is None) != (args.end is None):
            parser.error("use --date or supply both --start and --end")
        if args.start and args.end < args.start:
            parser.error("--end must be on or after --start")
        if args.command == "run":
            try:
                from .pipeline import run_pipeline
            except ModuleNotFoundError:
                parser.error("The pipeline requires DuckDB. Run python -m pip install -r requirements.txt")
            day = SAMPLE_DAY if args.sample else args.date
            try:
                days = backfill_days(day or args.start, day or args.end)
            except ValueError as exc:
                parser.error(str(exc))
            return run_pipeline(args.data_dir, cities, days, sample=args.sample)

        try:
            from .audit import run_audit
        except ModuleNotFoundError:
            parser.error("Audit requires DuckDB. Run python -m pip install -r requirements.txt")
        return run_audit(args.data_dir, cities, args.date or args.start, args.date or args.end)

    if args.command == "backfill":
        try:
            return run_backfill(args.data_dir, cities, args.start, args.end, dry_run=args.dry_run)
        except ValueError as exc:
            parser.error(str(exc))
        except ModuleNotFoundError:
            parser.error("Backfill requires DuckDB. Run python -m pip install -r requirements.txt")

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
