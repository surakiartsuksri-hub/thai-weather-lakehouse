import hashlib
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime, timedelta
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import duckdb

from thai_weather.__main__ import main
from thai_weather.bronze import SAMPLE_DAY, SAMPLES, ingest, partition
from thai_weather.silver import build_hourly, hourly_path
from thai_weather.source import CITIES, archive_url


class SilverTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "reader's data"
        self.key = (self.root, "bangkok", SAMPLE_DAY)
        self.target = hourly_path(*self.key)
        self.db = duckdb.connect()
        self.addCleanup(self.db.close)
        self.db.execute("SET TimeZone = 'UTC'")

    def test_two_cli_runs_produce_72_unique_city_hours(self):
        options = ["--data-dir", str(self.root)]
        for _ in range(2):
            with redirect_stdout(StringIO()):
                self.assertEqual(main(["ingest", "--sample", *options]), 0)
                self.assertEqual(main(["silver", "--date", str(SAMPLE_DAY), *options]), 0)
            files = self.root / "silver" / "city=*" / "date=*" / "hourly.parquet"
            result = self.db.execute(
                """
                SELECT count(*), count(DISTINCT (city, observed_at_utc)),
                       count(DISTINCT (city, observed_at_local)), count(DISTINCT source_sha256)
                FROM read_parquet(?)
                """,
                [str(files)],
            ).fetchone()
            self.assertEqual(result, (72, 72, 72, 3))
            self.assertEqual(len(list(self.root.rglob("*.parquet"))), 3)

    def test_physical_columns_and_lineage_match_every_source_hour(self):
        for city in CITIES:
            with self.subTest(city=city):
                ingest(self.root, city, SAMPLE_DAY, sample=True)
                path = build_hourly(self.root, city, SAMPLE_DAY)
                # Read physical columns only, without inferring city from the path.
                table = self.db.read_parquet(str(path), hive_partitioning=False)
                self.assertEqual(table.columns, [
                    "city", "observed_at_local", "observed_at_utc", "temperature_2m_c",
                    "relative_humidity_2m_pct", "precipitation_1h_mm", "source_sha256", "source_url",
                ])
                self.assertEqual([str(t) for t in table.types], [
                    "VARCHAR", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE",
                    "DOUBLE", "DOUBLE", "DOUBLE", "VARCHAR", "VARCHAR",
                ])
                raw = (SAMPLES / f"{city}.json").read_bytes()
                hours = json.loads(raw)["hourly"]
                rows = table.order("observed_at_local").fetchall()
                self.assertEqual(len(rows), 24)
                for i, row in enumerate(rows):
                    local = datetime.fromisoformat(hours["time"][i])
                    utc = (local - timedelta(hours=7)).replace(tzinfo=UTC)
                    self.assertEqual(row, (
                        city, local, utc, hours["temperature_2m"][i],
                        hours["relative_humidity_2m"][i], hours["precipitation"][i],
                        hashlib.sha256(raw).hexdigest(), archive_url(city, SAMPLE_DAY),
                    ))

    def test_missing_bronze_fails_without_fetching_or_blocking_other_cities(self):
        ingest(*self.key, sample=True)
        err = StringIO()
        args = ["silver", "--date", str(SAMPLE_DAY), "--data-dir", str(self.root)]
        with (
            patch("thai_weather.bronze.download") as fetch,
            redirect_stdout(StringIO()),
            redirect_stderr(err),
        ):
            self.assertEqual(main(args), 1)
            self.assertEqual(main([*args, "--city", "bangkok"]), 0)
            fetch.assert_not_called()
        self.assertIn("chiang-mai", err.getvalue())
        self.assertIn("phuket", err.getvalue())
        self.assertEqual(list(self.root.rglob("*.parquet")), [self.target])

    def test_changed_bronze_bytes_cannot_replace_valid_silver(self):
        ingest(*self.key, sample=True)
        original = build_hourly(*self.key).read_bytes()
        raw = partition(*self.key) / "weather.json"
        raw.write_bytes(raw.read_bytes() + b" ")
        with self.assertRaisesRegex(ValueError, "checksum"):
            build_hourly(*self.key)
        self.assertEqual(self.target.read_bytes(), original)

    def test_failed_replacement_cleans_staging_and_keeps_existing_file(self):
        ingest(*self.key, sample=True)
        original = build_hourly(*self.key).read_bytes()
        with patch.object(Path, "replace", side_effect=PermissionError("locked")):
            with self.assertRaises(PermissionError):
                build_hourly(*self.key)
        self.assertEqual(self.target.read_bytes(), original)
        self.assertEqual(list(self.target.parent.iterdir()), [self.target])
