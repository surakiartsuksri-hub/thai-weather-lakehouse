"""Run the four local pipeline stages and keep a separate record of each attempt."""

import json
import sys
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime
from http.client import HTTPException
from pathlib import Path
from time import perf_counter
from uuid import uuid4

import duckdb

from .audit import audit_partition
from .bronze import ingest
from .refresh import refresh
from .silver import build_hourly, hourly_path

Key = tuple[str, date]


@dataclass
class Stage:
    name: str
    counts: dict[str, int]
    status: str = "pending"
    elapsed_ms: float = 0
    failures: list[dict[str, str]] = field(default_factory=list)

    def visit(self, keys: list[Key], operation: Callable[[str, date], str]) -> None:
        """Finish independent city-days so a retry can reuse successful work."""
        for city, day in keys:
            try:
                outcome = operation(city, day)
            except (OSError, HTTPException, ValueError, OverflowError, duckdb.Error) as exc:
                self.failures.append({
                    "city": city,
                    "date": day.isoformat(),
                    "type": type(exc).__name__,
                    "message": str(exc),
                })
            else:
                self.counts[outcome] += 1

    def show(self) -> None:
        counts = " ".join(f"{key}={value}" for key, value in self.counts.items())
        print(f"{self.name:<10} {self.status:<7} {self.elapsed_ms:9.3f} ms  {counts}", flush=True)
        for failure in self.failures:
            key = f"{failure['date']} {failure['city']} " if "city" in failure else ""
            print(f"{self.name} {key}{failure['type']}: {failure['message']}", file=sys.stderr)


def _execute(stage: Stage, root: Path, keys: list[Key], sample: bool) -> None:
    if stage.name == "ingest":
        stage.visit(keys, lambda city, day: ingest(root, city, day, sample=sample))
        return
    if stage.name == "publish":
        result = refresh(root, publish_views=True)
        stage.counts.update(
            changed_sources=result.sources,
            changed_daily_rows=result.daily,
            weekly_rows_written=result.weekly,
        )
        return

    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        seen = set()

        def transform(city: str, day: date) -> str:
            path = hourly_path(root, city, day)
            if path.is_file() and not audit_partition(db, root, city, day, set()):
                return "reused"
            build_hourly(root, city, day)
            return "written"

        def audit(city: str, day: date) -> str:
            issues = audit_partition(db, root, city, day, seen)
            if issues:
                raise ValueError(" | ".join(issues))
            return "passed"

        if stage.name == "transform":
            stage.visit(keys, transform)
        elif stage.name == "audit":
            stage.visit(keys, audit)
            stage.counts["verified_hours"] = stage.counts["passed"] * 24
        else:
            raise ValueError(f"Unknown stage {stage.name}")


def _save(path: Path, record: dict, stages: list[Stage], started: float) -> None:
    """Replace the last checkpoint only after the new JSON is complete."""
    record["elapsed_ms"] = round((perf_counter() - started) * 1000, 3)
    record["stages"] = [asdict(stage) for stage in stages]
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    temp.replace(path)


def run_pipeline(data_dir: Path, cities: list[str], days: list[date], *, sample: bool) -> int:
    started = perf_counter()
    now = datetime.now(UTC)
    run_id = f"{now:%Y%m%dT%H%M%S%fZ}-{uuid4().hex}"
    log = data_dir / "runs" / f"{run_id}.json"
    keys = [(city, day) for day in days for city in cities]
    record = {
        "run_id": run_id,
        "started_at": now.isoformat(),
        "status": "running",
        "sample": sample,
        "cities": cities,
        "start": days[0].isoformat(),
        "end": days[-1].isoformat(),
        "city_days": len(keys),
    }
    stages = [
        Stage("ingest", {"written": 0, "cached": 0}),
        Stage("transform", {"written": 0, "reused": 0}),
        Stage("audit", {"passed": 0, "verified_hours": 0}),
        Stage("publish", {"changed_sources": 0, "changed_daily_rows": 0, "weekly_rows_written": 0}),
    ]
    try:
        log.parent.mkdir(parents=True, exist_ok=True)
        print(f"Run log: {log}", flush=True)
        for index, stage in enumerate(stages):
            stage.status = "running"
            _save(log, record, stages, started)
            tick = perf_counter()
            try:
                _execute(stage, data_dir, keys, sample)
            except Exception as exc:
                # Stage-wide errors (including database open/commit failures) have no city key.
                stage.failures.append({"type": type(exc).__name__, "message": str(exc)})
            stage.elapsed_ms = round((perf_counter() - tick) * 1000, 3)
            stage.status = "failed" if stage.failures else "success"
            stage.counts["failed"] = len(stage.failures)
            stage.show()
            if stage.failures:
                for remaining in stages[index + 1:]:
                    remaining.status = "skipped"
                record["status"] = "failed"
                break
        else:
            record["status"] = "success"
        record["finished_at"] = datetime.now(UTC).isoformat()
        _save(log, record, stages, started)
    except OSError as exc:
        print(f"Cannot record pipeline run in {log}: {exc}", file=sys.stderr)
        return 1

    if record["status"] == "failed":
        return 1
    print(f"Published to {data_dir / 'gold' / 'weather.duckdb'}")
    return 0
