import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import duckdb

from examples import verify_demo
from thai_weather.__main__ import main as cli


class DemoTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())) / "reader's demo"
        self.out = self.enterContext(redirect_stdout(StringIO()))
        self.err = self.enterContext(redirect_stderr(StringIO()))
        self.enterContext(patch("thai_weather.source.urlopen", side_effect=AssertionError("HTTP")))

    def run_demo(self):
        return verify_demo.main(["--data-dir", str(self.root)])

    def test_clean_demo_keeps_queryable_data_two_logs_and_one_report(self):
        self.assertEqual(self.run_demo(), 0, self.err.getvalue())
        self.assertIn("PASS: 72 unique city-hours", self.out.getvalue())
        self.assertEqual(len(list((self.root / "runs").glob("*.json"))), 2)
        html = self.root / "reports" / "weather-2025-09-01.html"
        self.assertIn("กรุงเทพฯ", html.read_text(encoding="utf-8"))
        self.assertEqual(len(verify_demo.check_catalog(self.root)), 3)

    def test_default_run_removes_its_temporary_lake(self):
        self.assertEqual(verify_demo.main([]), 0, self.err.getvalue())
        first_log = next(line for line in self.out.getvalue().splitlines() if line.startswith("Run log: "))
        self.assertFalse(Path(first_log.removeprefix("Run log: ")).parent.parent.exists())

    def test_refuses_an_existing_directory_before_running_any_stage(self):
        self.root.mkdir()
        marker = self.root / "keep.txt"
        marker.write_bytes(b"untouched")
        with patch.object(verify_demo, "cli", side_effect=AssertionError("unexpected write")):
            self.assertEqual(self.run_demo(), 1)
        self.assertIn("already exists", self.err.getvalue())
        self.assertEqual(list(self.root.iterdir()), [marker])
        self.assertEqual(marker.read_bytes(), b"untouched")

    def test_detects_incorrect_rain_even_when_counts_match(self):
        self.assertEqual(cli(["run", "--sample", "--data-dir", str(self.root)]), 0)
        with duckdb.connect(str(self.root / "gold" / "weather.duckdb")) as db:
            db.execute("UPDATE snapshot.daily_weather SET precipitation_total_mm = 0")
        with self.assertRaisesRegex(ValueError, "Daily snapshot"):
            verify_demo.check_catalog(self.root)

    def test_different_report_on_replay_fails_verification(self):
        with patch.object(verify_demo, "run_once", side_effect=[b"first", b"changed"]):
            self.assertEqual(self.run_demo(), 1)
        self.assertIn("Report changed on replay", self.err.getvalue())
        self.assertNotIn("PASS", self.out.getvalue())
