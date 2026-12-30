"""Build the offline sample twice and check the published results end to end."""

import argparse
import json
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import duckdb

from thai_weather.__main__ import main as cli
from thai_weather.bronze import SAMPLE_DAY

QUERY = Path(__file__).with_name("compare_cities.sql")
# Independently reproducible from the three saved ERA5 responses.
# City, hourly rows, distinct UTC hours, mean temperature (C), mean humidity (%).
EXPECTED = [
    ("bangkok", 24, 24, 30.08, 74.79),
    ("phuket", 24, 24, 27.33, 84.92),
    ("chiang-mai", 24, 24, 26.81, 86.46),
]


def check(label: str, actual, expected) -> None:
    if actual != expected:
        raise ValueError(f"{label}: expected {expected!r}, got {actual!r}")


def check_catalog(root: Path) -> list[tuple]:
    with duckdb.connect(str(root / "gold" / "weather.duckdb"), read_only=True) as db:
        check("Total hourly rows", db.execute("SELECT count(*) FROM silver_hourly").fetchone()[0], 72)
        hourly = db.execute(QUERY.read_text(encoding="utf-8")).fetchall()
        check("Hourly city comparison", hourly, EXPECTED)
        daily = db.execute("""
            SELECT city, local_date, observation_hours, round(temperature_mean_c, 2) AS mean_c,
                   round(humidity_mean_pct, 2), precipitation_hours, precipitation_total_mm
            FROM snapshot.daily_weather ORDER BY mean_c DESC, city
        """).fetchall()
        check("Daily snapshot", daily, [
            (city, SAMPLE_DAY, hours, temp, humidity, 23, None)
            for city, _, hours, temp, humidity in hourly
        ])
        weekly = db.execute("""
            SELECT city, local_date, observation_days, precipitation_days,
                   temperature_mean_c, humidity_mean_pct, precipitation_total_mm,
                   temperature_rank, humidity_rank, precipitation_rank
            FROM snapshot.weekly_weather ORDER BY city
        """).fetchall()
        check("Incomplete weekly windows", weekly, [
            (city, SAMPLE_DAY, 1, 0, None, None, None, None, None, None)
            for city, *_ in sorted(hourly)
        ])
    return hourly


def run_once(root: Path, *, replay: bool) -> bytes:
    before = set((root / "runs").glob("*.json"))
    started = perf_counter()
    if cli(["run", "--sample", "--data-dir", str(root)]):
        raise ValueError("Sample pipeline failed")
    if cli(["report", "--date", str(SAMPLE_DAY), "--data-dir", str(root)]):
        raise ValueError("Report export failed")
    elapsed = perf_counter() - started

    logs = set((root / "runs").glob("*.json")) - before
    check("New run logs", len(logs), 1)
    record = json.loads(logs.pop().read_bytes())
    check("Run status", record["status"], "success")
    counts = {stage["name"]: stage["counts"] for stage in record["stages"]}
    written, reused = (0, 3) if replay else (3, 0)
    check("Bronze", counts["ingest"], {"written": written, "cached": reused, "failed": 0})
    check("Silver", counts["transform"], {"written": written, "reused": reused, "failed": 0})
    check("Audit", counts["audit"], {"passed": 3, "verified_hours": 72, "failed": 0})
    check("Gold", counts["publish"], {
        "changed_sources": written, "changed_daily_rows": written,
        "weekly_rows_written": written, "failed": 0,
    })
    hourly = check_catalog(root)
    report = (root / "reports" / f"weather-{SAMPLE_DAY}.html").read_bytes()
    check("Report tables", report.count(b"<table>"), 2)
    check("Cities missing the next midnight", report.count(b"23/24"), 3)
    label = "Replay" if replay else "First build"
    print(f"{label} (run + report): {elapsed * 1000:.1f} ms")
    if not replay:
        print(f"{'City':<12} {'Hours':>6} {'Mean (C)':>10} {'RH (%)':>9}")
        for city, _, hours, temp, humidity in hourly:
            print(f"{city:<12} {hours:6} {temp:10.2f} {humidity:9.2f}")
    return report


def verify(root: Path) -> None:
    # A demo must never amend an existing lake or depend on cached samples.
    root.mkdir(parents=True, exist_ok=False)
    first = run_once(root, replay=False)
    second = run_once(root, replay=True)
    if first != second:
        raise ValueError("Report changed on replay")
    print("PASS: 72 unique city-hours, 3 daily rows, 3 incomplete weekly windows.")
    print("Replay reused all inputs, changed no snapshot rows and reproduced the same HTML.")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, help="keep results in a new directory")
    args = parser.parse_args(argv)
    try:
        if args.data_dir is None:
            with TemporaryDirectory() as tmp:
                verify(Path(tmp) / "demo")
            print("Temporary files removed. Use --data-dir with a new path to keep the demo.")
        else:
            verify(args.data_dir)
    except FileExistsError as exc:
        print(f"Demo needs a new directory. Path already exists: {exc.filename}", file=sys.stderr)
        return 1
    except (OSError, ValueError, KeyError, duckdb.Error) as exc:
        print(f"Demo failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
