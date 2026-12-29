import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import duckdb

from thai_weather.__main__ import main
from thai_weather.bronze import SAMPLES


class ReportTests(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(tmp) / "reader's lake"
        self.catalog = self.root / "gold" / "weather.duckdb"
        self.reports = self.root / "reports"
        self.sample = self.reports / "weather-2025-09-01.html"
        self.enterContext(patch("thai_weather.source.urlopen", side_effect=AssertionError("HTTP")))

    def command(self, *args, expected=0):
        out, err = StringIO(), StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main([*args, "--data-dir", str(self.root)])
        self.assertEqual(code, expected, err.getvalue())
        self.assertEqual(bool(err.getvalue()), bool(expected))
        return err.getvalue() if expected else out.getvalue()

    def test_sample_report_works_without_silver_or_network(self):
        self.command("run", "--sample")
        (self.root / "silver").rename(self.root / "unavailable")
        self.assertIn(str(self.sample), self.command("report"))
        html = self.sample.read_text(encoding="utf-8")
        self.assertEqual(html.count("<table>"), 2)
        self.assertEqual(html.count('<th scope="row">'), 6)
        for label in ("1 กันยายน 2025", "กรุงเทพฯ", "เชียงใหม่", "ภูเก็ต", "°C", "%", "มม.",
                      "ECMWF ERA5", "Open-Meteo", "CC BY 4.0", "รายวัน", "ย้อนหลัง 7 วัน"):
            self.assertIn(label, html)
        self.assertNotRegex(html, r"<(?:script|link|iframe|img)\b|\bsrc=|@import|url\((?!#)")
        daily, weekly = html.split('<section class="weekly"')
        self.assertIn("<td>30.08</td><td>74.79</td><td>—</td>", daily)
        self.assertEqual(daily.count("24/24"), 3)
        self.assertEqual(daily.count("23/24"), 3)
        self.assertEqual(weekly.count("1/7"), 3)
        self.assertEqual(weekly.count("0/7"), 3)
        self.assertNotIn("<small>", weekly)
        self.command("report", "--date", "2025-09-01")
        self.assertEqual(self.sample.read_bytes(), html.encode("utf-8"))

    def test_chosen_window_distinguishes_zero_from_missing_rain(self):
        sample = json.loads((SAMPLES / "bangkok.json").read_bytes())
        sample["hourly"]["precipitation"] = [0.0] * 24
        raw = json.dumps(sample, ensure_ascii=False).encode()
        days = [raw.replace(b"2025-09-01", f"2025-09-{d:02}".encode()) for d in range(1, 9)]
        with patch("thai_weather.bronze.download", side_effect=days):
            self.command("run", "--start", "2025-09-01", "--end", "2025-09-08", "--city", "bangkok")
        self.command("report")
        latest = (self.reports / "weather-2025-09-08.html").read_text(encoding="utf-8")
        self.assertIn("6/7", latest)
        self.assertNotIn("<td>0.00", latest)
        self.command("report", "--date", "2025-09-07")
        html = (self.reports / "weather-2025-09-07.html").read_text(encoding="utf-8")
        self.assertIn("1 กันยายน 2025 – 7 กันยายน 2025", html)
        self.assertIn("<td>0.00</td>", html)
        self.assertIn("<td>0.00<small>อันดับ 1</small></td>", html)
        self.assertEqual(html.count("7/7"), 2)
        self.assertEqual(html.count("ไม่มีข้อมูลสำหรับวันที่เลือก"), 4)

    def test_no_catalog_does_not_create_a_database_or_a_report(self):
        self.assertIn("run --sample", self.command("report", expected=1))
        self.assertFalse(self.root.exists())

    def test_snapshot_required_even_if_live_views_exist(self):
        self.catalog.parent.mkdir(parents=True)
        with duckdb.connect(str(self.catalog)) as db:
            db.execute("CREATE VIEW daily_weather AS SELECT DATE '2025-09-01' AS local_date")
        self.assertIn("refresh", self.command("report", expected=1))
        self.assertFalse(self.reports.exists())

    def test_unknown_day_does_not_silently_use_latest(self):
        self.command("run", "--sample", "--city", "phuket")
        error = self.command("report", "--date", "2025-09-02", expected=1)
        self.assertIn("2025-09-02", error)
        self.assertIn("2025-09-01", error)
        self.assertFalse(self.reports.exists())
        with self.assertRaises(SystemExit) as invalid:
            self.command("report", "--date", "2025-09-31")
        self.assertEqual(invalid.exception.code, 2)

    def test_failed_replace_preserves_previous_file_and_cleans_staging(self):
        self.command("run", "--sample", "--city", "bangkok")
        self.reports.mkdir()
        self.sample.write_bytes(b"previous report")
        with patch.object(Path, "replace", side_effect=PermissionError("locked")):
            self.assertIn("locked", self.command("report", expected=1))
        self.assertEqual(self.sample.read_bytes(), b"previous report")
        self.assertEqual(list(self.reports.iterdir()), [self.sample])
