"""Load an inclusive range of local dates, one city-day at a time."""

import sys
from collections import Counter
from datetime import date, timedelta
from http.client import HTTPException
from pathlib import Path

from .bronze import ingest
from .source import MAX_ATTEMPTS

MAX_DAYS = 31


def backfill_days(start: date, end: date) -> list[date]:
    count = (end - start).days + 1
    if count < 1:
        raise ValueError("--end must be on or after --start")
    if count > MAX_DAYS:
        raise ValueError(f"split the range into batches of at most {MAX_DAYS} days")
    return [start + timedelta(days=offset) for offset in range(count)]


def run_backfill(
    data_dir: Path, cities: list[str], start: date, end: date, *, dry_run: bool = False
) -> int:
    days = backfill_days(start, end)
    errors = (OSError, ValueError, HTTPException)
    if not dry_run:
        import duckdb

        from .silver import build_hourly

        errors += (duckdb.Error,)

    counts = Counter()
    for day in days:
        for city in cities:
            stage = "bronze"
            try:
                status = ingest(data_dir, city, day, dry_run=dry_run)
                counts[status] += 1
                if dry_run:
                    action = "would fetch" if status == "missing" else "cached"
                    print(f"{day}  {city:<12}  {action}, would build Silver")
                    continue

                # Retry a failed Silver write even if Bronze succeeded on an earlier run.
                stage = "silver"
                build_hourly(data_dir, city, day)
                counts["built"] += 1
                print(f"{day}  {city:<12}  bronze={status}  silver=written")
            except errors as exc:
                counts["failed"] += 1
                print(f"{day}  {city}  {stage} failed: {exc}", file=sys.stderr)

    total = len(days) * len(cities)
    if dry_run:
        attempts = counts["missing"] * MAX_ATTEMPTS
        summary = f"dry-run: {counts['missing']} to fetch (at most {attempts} HTTP attempts)"
    else:
        summary = f"backfill: {counts['written']} fetched, {counts['built']} Silver files built"
    unit = "city-day" if total == 1 else "city-days"
    print(f"{summary}, {counts['cached']} cached, {counts['failed']} failed, {total} {unit}")
    return int(counts["failed"] > 0)
