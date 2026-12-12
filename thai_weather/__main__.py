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
    load.add_argument("--city", choices=CITIES, help="default: all cities")
    load.add_argument("--data-dir", type=Path, default=Path("data"))
    args = parser.parse_args(argv)

    day = SAMPLE_DAY if args.sample else args.date
    cities = [args.city] if args.city else list(CITIES)
    failures = 0
    for city in cities:
        try:
            result = ingest(args.data_dir, city, day, sample=args.sample)
            print(f"{day}  {city:<12}  {result:<7}  24 hours")
        except (OSError, ValueError, HTTPException) as exc:
            failures += 1
            print(f"{day}  {city}  failed: {exc}", file=sys.stderr)
    return int(failures > 0)


if __name__ == "__main__":
    raise SystemExit(main())
