import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import timedelta
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import duckdb

from thai_weather.__main__ import main
from thai_weather.bronze import SAMPLE_DAY, ingest, partition
from thai_weather.silver import build_hourly, hourly_path
from thai_weather.source import CITIES


class AuditTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(temp) / "reader's lake"
        self.key = (self.root, "bangkok", SAMPLE_DAY)
        self.raw = partition(*self.key) / "weather.json"
        self.parquet = hourly_path(*self.key)
        self.one = ["--date", str(SAMPLE_DAY), "--city", "bangkok"]
        self.enterContext(patch("thai_weather.source.urlopen", side_effect=AssertionError("HTTP")))

    def audit(self, *options):
        out, err = StringIO(), StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main(["audit", "--data-dir", str(self.root), *options])
        return code, out.getvalue(), err.getvalue()

    def build(self, city="bangkok"):
        ingest(self.root, city, SAMPLE_DAY, sample=True)
        build_hourly(self.root, city, SAMPLE_DAY)

    def rewrite_silver(self, query):
        staged = self.root / "updated.parquet"
        with duckdb.connect() as db:
            db.read_parquet(str(self.parquet), hive_partitioning=False).create_view("original")
            db.sql(query).write_parquet(str(staged))
        staged.replace(self.parquet)

    def test_sample_passes_without_changing_files(self):
        for city in CITIES:
            self.build(city)

        def snapshot():
            return {
                p: (p.stat().st_mtime_ns, p.read_bytes())
                for p in self.root.rglob("*") if p.is_file()
            }

        before = snapshot()
        code, out, err = self.audit("--date", str(SAMPLE_DAY))
        self.assertEqual(code, 0, err)
        self.assertIn("3 passed, 0 failed", out)
        self.assertEqual(out.count("PASS  24 hours"), 3)
        self.assertEqual(snapshot(), before)

    def test_inclusive_range_finds_a_day_missing_from_both_layers(self):
        self.build()
        code, out, err = self.audit(
            "--start", "2025-09-01", "--end", "2025-09-02", "--city", "bangkok"
        )
        self.assertEqual(code, 1)
        self.assertIn("1 passed, 1 failed", out)
        self.assertIn("2025-09-02", err)
        self.assertIn("Bronze missing", err)
        self.assertIn("Silver missing", err)
        self.assertNotIn("phuket", out + err)

    def test_invalid_date_combinations_are_usage_errors(self):
        for options in [
            ["--start", "2025-09-01"],
            ["--date", "2025-09-01", "--end", "2025-09-01"],
            ["--start", "2025-09-02", "--end", "2025-09-01"],
        ]:
            with self.subTest(options=options), self.assertRaises(SystemExit) as error:
                self.audit(*options)
            self.assertEqual(error.exception.code, 2)
        self.assertFalse(self.root.exists())

    def test_partial_bronze_and_absent_silver_are_reported_together(self):
        self.raw.parent.mkdir(parents=True)
        self.raw.write_bytes(b"invalid JSON")
        code, _, err = self.audit(*self.one)
        self.assertEqual(code, 1)
        self.assertIn("Bronze missing manifest.json", err)
        self.assertIn("Bronze data", err)
        self.assertIn("Silver missing", err)
        self.assertEqual(self.raw.read_bytes(), b"invalid JSON")

    def test_bad_units_are_visible_even_when_the_manifest_is_stale(self):
        self.build()
        payload = json.loads(self.raw.read_bytes())
        payload["hourly_units"]["temperature_2m"] = "°F"
        self.raw.write_text(json.dumps(payload), encoding="utf-8")
        code, _, err = self.audit(*self.one)
        self.assertEqual(code, 1)
        self.assertIn("bad unit for temperature_2m", err)
        self.assertIn("checksum mismatch", err)
        self.assertIn("Silver stale source checksum", err)

    def test_duplicate_bronze_hour(self):
        self.build()
        payload = json.loads(self.raw.read_bytes())
        times = payload["hourly"]["time"]
        times[1] = times[0]
        self.raw.write_text(json.dumps(payload), encoding="utf-8")
        code, _, err = self.audit(*self.one)
        self.assertEqual(code, 1)
        self.assertIn("duplicate local hour", err)

    def test_duplicate_key_can_hide_a_gap_even_with_24_rows(self):
        self.build()
        self.rewrite_silver("""
            SELECT * FROM original WHERE hour(observed_at_local) <> 1
            UNION ALL
            SELECT * FROM original WHERE hour(observed_at_local) = 0
        """)
        code, _, err = self.audit(*self.one)
        self.assertEqual(code, 1)
        self.assertIn("Silver duplicate key", err)
        self.assertIn("Silver missing local hours: 01:00", err)

    def test_duplicate_key_across_partitions_and_orphaned_silver(self):
        self.build()
        second = hourly_path(self.root, "bangkok", SAMPLE_DAY + timedelta(days=1))
        second.parent.mkdir(parents=True)
        second.write_bytes(self.parquet.read_bytes())
        code, _, err = self.audit(
            "--start", "2025-09-01", "--end", "2025-09-02", "--city", "bangkok"
        )
        self.assertEqual(code, 1)
        self.assertIn("Bronze missing", err)
        self.assertIn("Silver duplicate key", err)
        self.assertIn("outside expected hours", err)

    def test_one_stale_checksum_fails_the_partition(self):
        self.build()
        self.rewrite_silver("""
            SELECT * REPLACE (
                CASE WHEN hour(observed_at_local) = 23 THEN 'stale'
                     ELSE source_sha256 END AS source_sha256
            ) FROM original
        """)
        code, _, err = self.audit(*self.one)
        self.assertEqual(code, 1)
        self.assertIn("Silver stale source checksum", err)
        self.assertNotIn("Bronze", err)

    def test_checks_physical_city_timestamps_and_measurements(self):
        self.build()
        self.rewrite_silver("""
            SELECT * REPLACE (
                'phuket' AS city,
                observed_at_utc + INTERVAL 1 HOUR AS observed_at_utc,
                NULL::DOUBLE AS precipitation_1h_mm
            ) FROM original
        """)
        code, _, err = self.audit(*self.one)
        self.assertEqual(code, 1)
        self.assertIn("Silver city differs", err)
        self.assertIn("UTC mismatch", err)
        self.assertIn("precipitation differs", err)

    def test_wrong_silver_unit_column(self):
        self.build()
        self.rewrite_silver("SELECT * RENAME (temperature_2m_c AS temperature_2m_f) FROM original")
        code, _, err = self.audit(*self.one)
        self.assertEqual(code, 1)
        self.assertIn("missing or mistyped columns: temperature_2m_c", err)

    def test_unreadable_parquet_does_not_stop_later_cities(self):
        for city in CITIES:
            self.build(city)
        self.parquet.write_bytes(b"broken")
        code, out, err = self.audit("--date", str(SAMPLE_DAY))
        self.assertEqual(code, 1)
        self.assertIn("Silver unreadable", err)
        self.assertIn("2 passed, 1 failed", out)
        self.assertEqual(self.parquet.read_bytes(), b"broken")
