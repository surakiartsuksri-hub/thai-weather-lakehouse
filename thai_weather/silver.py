"""Transform a verified Bronze city-day into one typed hourly Parquet file."""

import tempfile
from datetime import date
from pathlib import Path

import duckdb

from .bronze import read_verified
from .source import TIMEZONE

# Bronze verifies the array lengths and ordering before we unnest them in parallel.
HOURLY_SQL = """
    WITH readings AS (
        SELECT
            unnest($times::TIMESTAMP[]) AS observed_at_local,
            unnest($temperatures::DOUBLE[]) AS temperature_2m_c,
            unnest($humidities::DOUBLE[]) AS relative_humidity_2m_pct,
            unnest($totals::DOUBLE[]) AS precipitation_1h_mm
    )
    SELECT
        $city::VARCHAR AS city,
        observed_at_local,
        timezone($zone, observed_at_local) AS observed_at_utc,
        temperature_2m_c,
        relative_humidity_2m_pct,
        precipitation_1h_mm,
        $sha256::VARCHAR AS source_sha256,
        $url::VARCHAR AS source_url
    FROM readings
    ORDER BY observed_at_local
"""


def hourly_path(data_dir: Path, city: str, day: date) -> Path:
    return data_dir / "silver" / f"city={city}" / f"date={day}" / "hourly.parquet"


def build_hourly(data_dir: Path, city: str, day: date) -> Path:
    """Rebuild a single city-day without appending to an existing partition."""
    hourly, source = read_verified(data_dir, city, day)
    params = {
        "city": city,
        "zone": TIMEZONE,
        "times": hourly["time"],
        "temperatures": hourly["temperature_2m"],
        "humidities": hourly["relative_humidity_2m"],
        "totals": hourly["precipitation"],
        "sha256": source["sha256"],
        "url": source["source_url"],
    }
    target = hourly_path(data_dir, city, day)
    target.parent.mkdir(parents=True, exist_ok=True)
    # Keep staging files out of Parquet scans and on the same volume as the target.
    with tempfile.TemporaryDirectory(dir=target.parent, prefix=".pending-") as tmp:
        staged = Path(tmp) / "hourly.tmp"
        with duckdb.connect() as connection:
            connection.sql(HOURLY_SQL, params=params).write_parquet(str(staged), compression="zstd")
        staged.replace(target)
    return target
