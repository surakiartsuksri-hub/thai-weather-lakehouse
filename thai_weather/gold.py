"""Expose the Silver Parquet files as queryable DuckDB views."""

import sys
from datetime import date
from pathlib import Path

import duckdb

DAILY_SQL = Path(__file__).with_name("sql") / "daily_weather.sql"
HOURLY_GLOB = "city=*/date=*/hourly.parquet"


def build_gold(data_dir: Path) -> Path:
    """Register both views together. The catalog keeps a live reference to Silver."""
    silver = (data_dir / "silver").resolve()
    if not any(silver.glob(HOURLY_GLOB)):
        raise FileNotFoundError("No Silver files found. Run silver or backfill first.")

    catalog = data_dir / "gold" / "weather.duckdb"
    catalog.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(catalog)) as db:
        db.execute("BEGIN TRANSACTION")
        db.read_parquet(str(silver / HOURLY_GLOB), hive_partitioning=False).create_view(
            "silver_hourly", replace=True
        )
        db.execute(DAILY_SQL.read_text(encoding="utf-8"))
        db.execute("COMMIT")
    return catalog


def run_gold(data_dir: Path, city: str | None, day: date | None) -> int:
    """Filter only the preview so the next midnight can contribute to today's total."""
    try:
        catalog = build_gold(data_dir)
        with duckdb.connect(str(catalog), read_only=True) as db:
            result = db.sql(
                """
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
                WHERE ($city IS NULL OR city = $city)
                  AND ($day IS NULL OR local_date = $day)
                ORDER BY local_date, city
                """,
                params={"city": city, "day": day},
            )
            print(f"daily_weather in {catalog}")
            result.show(max_width=140)
    except (OSError, duckdb.Error) as exc:
        print(f"gold failed: {exc}", file=sys.stderr)
        return 1
    return 0
