import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import date
from io import StringIO
from pathlib import Path
from unittest.mock import call, patch

import duckdb

from thai_weather.__main__ import main
from thai_weather.bronze import SAMPLE_DAY, SAMPLES, ingest, partition
from thai_weather.silver import hourly_path
from thai_weather.source import CITIES, archive_url


class BackfillTests(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(tmp) / "weather"
        self.request = self.enterContext(
            patch("thai_weather.source.urlopen", side_effect=AssertionError("unexpected HTTP"))
        )

    def run_range(self, start, end, *options):
        args = ["backfill", "--data-dir", str(self.root), "--start", start, "--end", end]
        out, err = StringIO(), StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main([*args, *options])
        return code, out.getvalue(), err.getvalue()

    def test_dry_run_includes_leap_day_and_leaves_no_directory(self):
        code, out, err = self.run_range("2024-02-28", "2024-03-01", "--dry-run")
        self.assertEqual(code, 0, err)
        self.assertIn("2024-02-29", out)
        self.assertIn("9 to fetch (at most 27 HTTP attempts)", out)
        self.assertFalse(self.root.exists())
        self.request.assert_not_called()

    def test_dry_run_counts_only_missing_city_days(self):
        for city in CITIES:
            ingest(self.root, city, SAMPLE_DAY, sample=True)
        code, out, err = self.run_range("2025-09-01", "2025-09-02", "--dry-run")
        self.assertEqual(code, 0, err)
        self.assertIn("3 to fetch (at most 9 HTTP attempts), 3 cached", out)
        self.assertEqual(len(list(self.root.rglob("weather.json"))), 3)
        self.assertFalse((self.root / "silver").exists())
        self.request.assert_not_called()

    def test_range_limit_and_bad_dates_are_checked_before_work(self):
        code, out, err = self.run_range("2025-01-01", "2025-01-31", "--dry-run")
        self.assertEqual(code, 0, err)
        self.assertIn("93 to fetch (at most 279 HTTP attempts)", out)
        for start, end in [
            ("2025-01-01", "2025-02-01"),
            ("2025-01-02", "2025-01-01"),
            ("2025-02-29", "2025-03-01"),
        ]:
            with self.subTest(start=start, end=end), self.assertRaises(SystemExit) as error:
                self.run_range(start, end)
            self.assertEqual(error.exception.code, 2)
        self.assertFalse(self.root.exists())
        self.request.assert_not_called()

    @patch("thai_weather.source.time.sleep")
    def test_transient_failure_stops_after_three_attempts(self, sleep):
        self.request.side_effect = TimeoutError("offline")
        code, out, err = self.run_range("2025-09-01", "2025-09-01", "--city", "phuket")
        self.assertEqual(code, 1)
        self.assertIn("1 failed, 1 city-day", out)
        self.assertIn("phuket  bronze failed", err)
        self.assertEqual(self.request.call_count, 3)
        self.assertEqual(sleep.call_count, 2)
        self.assertFalse(self.root.exists())

    @patch("thai_weather.bronze.download")
    def test_resume_downloads_only_failed_middle_day(self, fetch):
        raw = (SAMPLES / "bangkok.json").read_bytes()
        # Shift the timestamps in memory to exercise a month boundary offline.
        fetch.side_effect = [
            raw.replace(b"2025-09-01", b"2025-08-31"),
            TimeoutError("offline"),
            raw.replace(b"2025-09-01", b"2025-09-02"),
            raw,
        ]
        args = ("2025-08-31", "2025-09-02", "--city", "bangkok")
        code, out, err = self.run_range(*args)
        self.assertEqual(code, 1)
        self.assertIn("2025-09-01  bangkok  bronze failed", err)
        self.assertIn("2 fetched, 2 Silver files built", out)
        self.assertFalse(partition(self.root, "bangkok", SAMPLE_DAY).exists())
        self.assertEqual(len(list(self.root.rglob("*.parquet"))), 2)

        code, out, err = self.run_range(*args)
        self.assertEqual(code, 0, err)
        self.assertIn("1 fetched, 3 Silver files built, 2 cached", out)
        self.assertEqual(self.run_range(*args)[0], 0)
        days = (date(2025, 8, 31), SAMPLE_DAY, date(2025, 9, 2), SAMPLE_DAY)
        self.assertEqual(fetch.call_args_list, [call(archive_url("bangkok", day)) for day in days])
        files = self.root / "silver" / "city=*" / "date=*" / "hourly.parquet"
        with duckdb.connect() as db:
            rows = db.execute(
                "SELECT count(*), count(DISTINCT observed_at_utc) FROM read_parquet(?)",
                [str(files)],
            ).fetchall()
        self.assertEqual(rows, [(72, 72)])

    def test_silver_failure_resumes_from_cached_bronze(self):
        args = ("2025-09-01", "2025-09-01", "--city", "phuket")
        key = (self.root, "phuket", SAMPLE_DAY)
        ingest(*key, sample=True)
        with patch("thai_weather.silver.build_hourly", side_effect=duckdb.Error("write error")):
            code, _, err = self.run_range(*args)
        self.assertEqual(code, 1)
        self.assertIn("silver failed", err)
        self.assertFalse(hourly_path(*key).exists())
        self.assertEqual(self.run_range(*args)[0], 0)
        self.assertTrue(hourly_path(*key).is_file())
        self.request.assert_not_called()

    def test_dry_run_and_backfill_preserve_corrupt_partitions(self):
        key = (self.root, "bangkok", SAMPLE_DAY)
        ingest(*key, sample=True)
        raw = partition(*key) / "weather.json"
        raw.write_bytes(b"damaged")
        for options in (["--dry-run"], []):
            code, _, err = self.run_range(
                "2025-09-01", "2025-09-01", "--city", "bangkok", *options
            )
            self.assertEqual(code, 1)
            self.assertIn("checksum", err)
        self.assertEqual(raw.read_bytes(), b"damaged")
        self.assertFalse(hourly_path(*key).exists())
        self.request.assert_not_called()
