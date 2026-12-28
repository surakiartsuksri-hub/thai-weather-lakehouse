"""Publish changed local dates and their dependent seven-day comparisons atomically."""

import hashlib
import sys
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import duckdb

from .audit import check_silver
from .bronze import read_verified
from .gold import DAILY_SQL, WEEKLY_SQL, register_live_views, register_model
from .silver import hourly_path
from .source import CITIES

Key = tuple[str, date]
Hashes = tuple[str, str]


@dataclass(frozen=True)
class RefreshResult:
    sources: int
    daily: int
    weekly: int


def _inventory(data_dir: Path) -> set[Key]:
    """Inspect both layers so a half-written partition cannot look like a deletion."""
    keys = set()
    for layer in ("bronze", "silver"):
        for folder in (data_dir / layer).glob("city=*/date=*"):
            city = folder.parent.name.removeprefix("city=")
            day = date.fromisoformat(folder.name.removeprefix("date="))
            if city not in CITIES or folder.name != f"date={day}":
                raise ValueError(f"Unexpected partition: {folder}")
            keys.add((city, day))
    if not keys:
        raise ValueError("No input partitions. Run ingest and silver or backfill first.")
    return keys


def _check_inputs(
    db: duckdb.DuckDBPyConnection, root: Path, keys: set[Key], previous: dict[Key, Hashes]
) -> dict[Key, Hashes]:
    current = {}
    for city, day in sorted(keys):
        try:
            hourly, source = read_verified(root, city, day)
        except ValueError as exc:
            raise ValueError(f"{city} {day}: invalid Bronze input: {exc}") from exc
        path = hourly_path(root, city, day)
        with path.open("rb") as handle:
            silver_hash = hashlib.file_digest(handle, "sha256").hexdigest()
        hashes = source["sha256"], silver_hash
        if previous.get((city, day)) != hashes:
            issues = check_silver(db, path, city, day, hourly, source["sha256"], set())
            if issues:
                raise ValueError(f"{city} {day}: {', '.join(issues)}. Rebuild Silver and retry.")
        current[city, day] = hashes
    return current


def _daily(db: duckdb.DuckDBPyConnection, files: list[str]) -> int:
    """Use connection-local inputs so the live views keep reading the entire lake."""
    if files:
        db.execute("""
            CREATE TEMP TABLE silver_hourly AS
            FROM read_parquet(?, hive_partitioning = false)
        """, [files])
        register_model(db, DAILY_SQL, temporary=True)
    else:
        # Removing an isolated partition leaves no hourly input for this batch.
        db.execute("CREATE TEMP VIEW daily_weather AS FROM snapshot.daily_weather LIMIT 0")

    db.execute("""
        CREATE TABLE IF NOT EXISTS snapshot.daily_weather AS FROM daily_weather LIMIT 0;
        CREATE TEMP TABLE candidates AS
            SELECT city, local_date FROM changes
            UNION SELECT city, local_date - 1 FROM changes;
        CREATE TEMP TABLE batch AS
            FROM daily_weather SEMI JOIN candidates USING (city, local_date);

        -- Only a changed midnight reading can affect the previous day's total.
        CREATE TEMP TABLE changed_days AS
            WITH prior AS (
                FROM snapshot.daily_weather SEMI JOIN candidates USING (city, local_date)
            )
            SELECT city, local_date
            FROM prior FULL JOIN batch USING (city, local_date)
            WHERE prior IS DISTINCT FROM batch;
        DELETE FROM snapshot.daily_weather USING changed_days
            WHERE daily_weather.city = changed_days.city
              AND daily_weather.local_date = changed_days.local_date;
        INSERT INTO snapshot.daily_weather BY NAME
            FROM batch SEMI JOIN changed_days USING (city, local_date);
    """)
    return db.execute("SELECT count(*) FROM changed_days").fetchone()[0]


def _weekly(db: duckdb.DuckDBPyConnection) -> int:
    db.execute("""
        -- A changed day influences seven possible end dates. Include all cities
        -- on each date for ranks, plus six days of history for each window.
        CREATE TEMP TABLE endings AS
            SELECT DISTINCT local_date + i::INTEGER AS local_date
            FROM changed_days CROSS JOIN range(7) AS offsets(i);
        CREATE OR REPLACE TEMP VIEW daily_weather AS
            SELECT d.* FROM snapshot.daily_weather d
            SEMI JOIN endings e ON d.local_date BETWEEN e.local_date - 6 AND e.local_date;
    """)
    register_model(db, WEEKLY_SQL, temporary=True)
    db.execute("""
        CREATE TABLE IF NOT EXISTS snapshot.weekly_weather AS FROM weekly_weather LIMIT 0;
        DELETE FROM snapshot.weekly_weather WHERE local_date IN (FROM endings);
    """)
    return db.execute("""
        INSERT INTO snapshot.weekly_weather BY NAME
        FROM weekly_weather SEMI JOIN endings USING (local_date)
    """).fetchone()[0]


def refresh(data_dir: Path, *, full: bool = False, publish_views: bool = False) -> RefreshResult:
    """Optionally publish the live view definitions in the snapshot transaction."""
    keys = _inventory(data_dir)
    catalog = data_dir / "gold" / "weather.duckdb"
    catalog.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(catalog)) as db:
        db.execute("SET TimeZone = 'UTC'")
        db.execute("BEGIN TRANSACTION")
        db.execute("CREATE SCHEMA IF NOT EXISTS snapshot")
        if full:
            db.execute("""
                DROP TABLE IF EXISTS snapshot.processed_sources;
                DROP TABLE IF EXISTS snapshot.daily_weather;
                DROP TABLE IF EXISTS snapshot.weekly_weather;
            """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS snapshot.processed_sources (
                city VARCHAR, local_date DATE, source_sha256 VARCHAR NOT NULL,
                silver_sha256 VARCHAR NOT NULL, PRIMARY KEY (city, local_date)
            )
        """)
        previous = {
            (city, day): (source, silver)
            for city, day, source, silver in db.execute("FROM snapshot.processed_sources").fetchall()
        }
        current = _check_inputs(db, data_dir, keys, previous)
        if publish_views:
            # Register persistent views before the batch creates temporary namesakes.
            register_live_views(db, data_dir)
        changed = {k for k in keys | previous.keys() if previous.get(k) != current.get(k)}
        if not changed:
            db.execute("COMMIT" if publish_views else "ROLLBACK")
            return RefreshResult(0, 0, 0)

        db.execute("CREATE TEMP TABLE changes AS FROM snapshot.processed_sources LIMIT 0")
        db.executemany(
            "INSERT INTO changes VALUES (?, ?, ?, ?)",
            [(*key, *current.get(key, (None, None))) for key in sorted(changed)],
        )
        # D-1 supplies the previous day's observations, D+1 supplies D's final hour.
        needed = {(city, day + timedelta(days=i)) for city, day in changed for i in (-1, 0, 1)}
        files = [str(hourly_path(data_dir, *key)) for key in sorted(needed & keys)]
        daily = _daily(db, files)
        weekly = _weekly(db) if daily else 0
        db.execute("""
            DELETE FROM snapshot.processed_sources USING changes
                WHERE processed_sources.city = changes.city
                  AND processed_sources.local_date = changes.local_date;
            INSERT INTO snapshot.processed_sources FROM changes WHERE source_sha256 IS NOT NULL;
            COMMIT;
        """)
        return RefreshResult(len(changed), daily, weekly)


def run_refresh(data_dir: Path, *, full: bool = False) -> int:
    try:
        result = refresh(data_dir, full=full)
    except (OSError, ValueError, OverflowError, duckdb.Error) as exc:
        print(f"refresh failed: {exc}", file=sys.stderr)
        return 1
    print(
        f"refresh: {result.sources} changed sources, {result.daily} changed daily rows, "
        f"{result.weekly} weekly rows written"
    )
    return 0
