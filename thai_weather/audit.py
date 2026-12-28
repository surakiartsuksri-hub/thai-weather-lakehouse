"""Read-only coverage and quality checks for the requested city-days."""

import sys
from datetime import date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb

from .bronze import identity, partition, verify_manifest
from .silver import hourly_path
from .source import TIMEZONE, archive_url, validate

SILVER_COLUMNS = {
    "city": "VARCHAR",
    "observed_at_local": "TIMESTAMP",
    "observed_at_utc": "TIMESTAMP WITH TIME ZONE",
    "temperature_2m_c": "DOUBLE",
    "relative_humidity_2m_pct": "DOUBLE",
    "precipitation_1h_mm": "DOUBLE",
    "source_sha256": "VARCHAR",
    "source_url": "VARCHAR",
}


def check_bronze(
    directory: Path, city: str, day: date
) -> tuple[dict | None, str | None, list[str]]:
    """Check content and manifest independently, even when the digest has changed."""
    try:
        raw = (directory / "weather.json").read_bytes()
    except FileNotFoundError:
        return None, None, ["Bronze missing weather.json"]
    except OSError as exc:
        return None, None, [f"Bronze unreadable: {exc}"]

    issues = []
    expected = identity(raw, city, day)
    try:
        verify_manifest(directory, expected)
    except FileNotFoundError:
        issues.append("Bronze missing manifest.json")
    except (OSError, ValueError) as exc:
        issues.append(f"Bronze manifest: {exc}")

    hourly = None
    try:
        hourly = validate(raw, city, day)
    except (ValueError, OverflowError) as exc:
        issues.append(f"Bronze data: {exc}")
    return hourly, expected["sha256"], issues


def check_silver(
    db: duckdb.DuckDBPyConnection,
    path: Path,
    city: str,
    day: date,
    hourly: dict | None,
    digest: str | None,
    seen: set[tuple[str, datetime]],
) -> list[str]:
    """Check the physical rows, then compare each reading to its local Bronze hour."""
    if not path.is_file():
        return ["Silver missing hourly.parquet"]
    # Read the actual city field. Inferring it from the folder can hide misplaced rows.
    table = db.read_parquet(str(path), hive_partitioning=False)
    schema = dict(zip(table.columns, map(str, table.types)))
    invalid = [name for name, kind in SILVER_COLUMNS.items() if schema.get(name) != kind]
    if invalid:
        return [f"Silver missing or mistyped columns: {', '.join(invalid)}"]

    rows = table.project(", ".join(SILVER_COLUMNS)).fetchall()
    issues = set()
    if len(rows) != 24:
        issues.add(f"Silver expected 24 rows, found {len(rows)}")
    expected = {datetime.combine(day, time(h)) for h in range(24)}
    present = set()
    zone = ZoneInfo(TIMEZONE)
    url = archive_url(city, day)
    for slug, local, utc, temp, humidity, precip, checksum, source_url in rows:
        if (slug, utc) in seen:
            issues.add(f"Silver duplicate key ({slug}, {utc})")
        seen.add((slug, utc))
        if slug != city:
            issues.add("Silver city differs from partition")
        if digest is not None and checksum != digest:
            issues.add("Silver stale source checksum")
        if source_url != url:
            issues.add("Silver source URL mismatch")
        if local not in expected:
            issues.add("Silver local timestamp outside expected hours")
            continue
        present.add(local)
        if utc != local.replace(tzinfo=zone):
            issues.add(f"Silver UTC mismatch at {local:%H:%M}")
        if hourly is not None:
            for metric, value in (
                ("temperature_2m", temp),
                ("relative_humidity_2m", humidity),
                ("precipitation", precip),
            ):
                if value != hourly[metric][local.hour]:
                    issues.add(f"Silver {metric} differs from Bronze at {local:%H:%M}")
    if missing := expected - present:
        hours = ", ".join(t.strftime("%H:%M") for t in sorted(missing))
        issues.add(f"Silver missing local hours: {hours}")
    return sorted(issues)


def audit_partition(
    db: duckdb.DuckDBPyConnection,
    data_dir: Path,
    city: str,
    day: date,
    seen: set[tuple[str, datetime]],
) -> list[str]:
    """Return all issues for one city-day, sharing duplicate detection across the run."""
    hourly, digest, issues = check_bronze(partition(data_dir, city, day), city, day)
    path = hourly_path(data_dir, city, day)
    try:
        issues.extend(check_silver(db, path, city, day, hourly, digest, seen))
    except (duckdb.Error, OSError, ValueError, OverflowError) as exc:
        issues.append(f"Silver unreadable: {exc}")
    return issues


def run_audit(data_dir: Path, cities: list[str], start: date, end: date) -> int:
    """Visit expected paths, including days missing from both layers."""
    seen = set()
    passed = failed = 0
    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        for offset in range((end - start).days + 1):
            day = start + timedelta(days=offset)
            for city in cities:
                issues = audit_partition(db, data_dir, city, day, seen)
                if issues:
                    failed += 1
                    for issue in issues:
                        print(f"{day}  {city:<12}  FAIL  {issue}", file=sys.stderr)
                else:
                    passed += 1
                    print(f"{day}  {city:<12}  PASS  24 hours")
    total = passed + failed
    unit = "city-day" if total == 1 else "city-days"
    print(f"audit: {passed} passed, {failed} failed, {total} {unit} checked")
    return int(failed > 0)
