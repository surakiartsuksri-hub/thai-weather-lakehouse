"""Publish a validated raw response and its manifest as one partition."""

import hashlib
import json
import tempfile
from datetime import UTC, date, datetime
from pathlib import Path

from .source import archive_url, download, validate

SAMPLE_DAY = date(2025, 9, 1)
SAMPLES = Path(__file__).resolve().parents[1] / "examples" / SAMPLE_DAY.isoformat()


def partition(data_dir: Path, city: str, day: date) -> Path:
    return data_dir / "bronze" / f"city={city}" / f"date={day}"


def identity(raw: bytes, city: str, day: date) -> dict:
    return {
        "version": 1,
        "city": city,
        "date": day.isoformat(),
        "source_url": archive_url(city, day),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "hours": 24,
    }


def verify_manifest(directory: Path, expected: dict) -> None:
    """Compare the manifest to an identity computed from the raw response."""
    manifest = json.loads((directory / "manifest.json").read_bytes())
    if not isinstance(manifest, dict) or any(manifest.get(k) != v for k, v in expected.items()):
        raise ValueError(f"manifest or checksum mismatch in {directory}")


def read_verified(data_dir: Path, city: str, day: date) -> tuple[dict, dict]:
    """Return the hourly values and the identity verified against the same bytes."""
    directory = partition(data_dir, city, day)
    raw = (directory / "weather.json").read_bytes()
    expected = identity(raw, city, day)
    verify_manifest(directory, expected)
    return validate(raw, city, day), expected


def read_partition(data_dir: Path, city: str, day: date) -> dict:
    hourly, _ = read_verified(data_dir, city, day)
    return hourly


def ingest(
    data_dir: Path, city: str, day: date, *, sample: bool = False, dry_run: bool = False
) -> str:
    """Verify existing data, or report missing data without fetching it in a dry run."""
    url = archive_url(city, day)
    if sample and day != SAMPLE_DAY:
        raise ValueError(f"sample is only available for {SAMPLE_DAY}")
    target = partition(data_dir, city, day)
    if target.exists():
        read_partition(data_dir, city, day)
        return "cached"
    if dry_run:
        return "missing"

    raw = (SAMPLES / f"{city}.json").read_bytes() if sample else download(url)
    validate(raw, city, day)
    manifest = {
        **identity(raw, city, day),
        "ingested_at_utc": datetime.now(UTC).isoformat(),
        "mode": "sample" if sample else "live",
    }
    target.parent.mkdir(parents=True, exist_ok=True)
    # Staging on the same filesystem keeps incomplete writes out of the lake.
    with tempfile.TemporaryDirectory(dir=target.parent, prefix=".pending-") as tmp:
        staged = Path(tmp)
        (staged / "weather.json").write_bytes(raw)
        (staged / "manifest.json").write_text(
            json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
        )
        staged.rename(target)
    return "written"
