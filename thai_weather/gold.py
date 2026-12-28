"""Expose the Silver Parquet files as queryable DuckDB views."""

import sys
from datetime import date
from pathlib import Path

import duckdb

DAILY_SQL = Path(__file__).with_name("sql") / "daily_weather.sql"
WEEKLY_SQL = DAILY_SQL.with_name("weekly_weather.sql")
HOURLY_GLOB = "city=*/date=*/hourly.parquet"

DAILY_PREVIEW = """
    SELECT local_date, city,
           observations_complete AS obs_complete,
           round(temperature_min_c, 1) AS low_c,
           round(temperature_mean_c, 1) AS mean_c,
           round(temperature_max_c, 1) AS high_c,
           round(humidity_mean_pct, 1) AS rh_pct,
           round(precipitation_total_mm, 2) AS precip_mm,
           precipitation_hours AS precip_hours,
           precipitation_complete AS precip_complete
    FROM daily_weather
"""
WEEKLY_PREVIEW = """
    SELECT local_date, city, observation_days AS obs_days, precipitation_days AS precip_days,
           temperature_mean_c AS mean_c, temperature_rank AS temp_rank,
           humidity_mean_pct AS rh_pct, humidity_rank AS rh_rank,
           precipitation_total_mm AS rain_mm, precipitation_rank AS rain_rank
    FROM weekly_weather
"""


def register_model(db: duckdb.DuckDBPyConnection, model: Path, *, temporary: bool = False) -> None:
    """Run the same SELECT over live files or the inputs of an incremental batch."""
    scope = "TEMP" if temporary else ""
    query = model.read_text(encoding="utf-8")
    db.execute(f'CREATE OR REPLACE {scope} VIEW "{model.stem}" AS {query}')


def register_live_views(db: duckdb.DuckDBPyConnection, data_dir: Path) -> None:
    """Register the Parquet scan and both SQL models inside the caller's transaction."""
    silver = (data_dir / "silver").resolve()
    db.read_parquet(str(silver / HOURLY_GLOB), hive_partitioning=False).create_view(
        "silver_hourly", replace=True
    )
    register_model(db, DAILY_SQL)
    register_model(db, WEEKLY_SQL)


def build_gold(data_dir: Path) -> Path:
    """Register all views together. The catalog keeps a live reference to Silver."""
    if not any((data_dir / "silver").glob(HOURLY_GLOB)):
        raise FileNotFoundError("No Silver files found. Run silver or backfill first.")
    catalog = data_dir / "gold" / "weather.duckdb"
    catalog.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(catalog)) as db:
        db.execute("BEGIN TRANSACTION")
        register_live_views(db, data_dir)
        db.execute("COMMIT")
    return catalog


def run_gold(data_dir: Path, city: str | None, day: date | None, *, weekly: bool = False) -> int:
    """Apply preview filters after computing midnight totals, windows and city ranks."""
    try:
        catalog = build_gold(data_dir)
        with duckdb.connect(str(catalog), read_only=True) as db:
            result = db.sql(
                (WEEKLY_PREVIEW if weekly else DAILY_PREVIEW)
                + """
                WHERE ($city IS NULL OR city = $city)
                  AND ($day IS NULL OR local_date = $day)
                ORDER BY local_date, city
                """,
                params={"city": city, "day": day},
            )
            view = "weekly_weather" if weekly else "daily_weather"
            print(f"{view} in {catalog}")
            result.show(max_width=140)
    except (OSError, duckdb.Error) as exc:
        print(f"gold failed: {exc}", file=sys.stderr)
        return 1
    return 0
