import json
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import date, timedelta
from decimal import Decimal
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import duckdb

from examples.preview_weekly import load_example
from thai_weather.__main__ import main
from thai_weather.bronze import SAMPLE_DAY, SAMPLES, ingest
from thai_weather.gold import WEEKLY_SQL, build_gold
from thai_weather.silver import build_hourly


class WeeklyWeatherTests(unittest.TestCase):
    def setUp(self):
        self.db = self.enterContext(duckdb.connect())
        load_example(self.db)
        self.db.execute(WEEKLY_SQL.read_text(encoding="utf-8"))

    def metrics(self, city, day):
        return self.db.execute("""
            SELECT observation_days, precipitation_days,
                   temperature_mean_c, temperature_rank, humidity_mean_pct, humidity_rank,
                   precipitation_total_mm, precipitation_rank
            FROM weekly_weather WHERE city = ? AND local_date = ?
        """, [city, date(2025, 9, day)]).fetchone()

    def test_window_includes_today_and_drops_the_oldest_day(self):
        self.assertEqual(self.metrics("bangkok", 6), (6, 6, None, None, None, None, None, None))
        self.assertEqual(self.metrics("bangkok", 7), (7, 7, 29, 1, 74, 2, 28, 1))
        self.assertEqual(self.metrics("bangkok", 8), (7, 7, 30, 1, 75, 2, 35, 1))

    def test_missing_date_cannot_be_replaced_by_an_older_row(self):
        self.assertIsNone(self.metrics("phuket", 2))
        # Seven rows exist by Sep 8, but Sep 1 is outside the window.
        self.assertEqual(self.metrics("phuket", 8), (6, 6, None, None, None, None, None, None))
        self.assertEqual(self.metrics("chiang-mai", 8), (7, 7, 27, 2, 80, 1, 0, 2))

    def test_recovered_city_ties_for_first_without_skipping_second(self):
        self.assertEqual(self.metrics("phuket", 9), (7, 7, 31, 1, 86, 1, 84, 1))
        self.assertEqual(self.metrics("bangkok", 9), (7, 7, 31, 1, 76, 3, 42, 2))
        self.assertEqual(self.metrics("chiang-mai", 9), (7, 7, 28, 2, 81, 2, 0, 3))

    def test_ties_use_the_published_precision(self):
        self.db.execute("""
            UPDATE daily_weather SET
                temperature_mean_c = temperature_mean_c + 0.004,
                humidity_mean_pct = humidity_mean_pct - 10.004,
                precipitation_total_mm = precipitation_total_mm / 2 + 0.0001
            WHERE city = 'phuket'
        """)
        self.assertEqual(self.metrics("phuket", 9), (7, 7, 31, 1, 76, 2, 42, 1))
        self.assertEqual(self.metrics("bangkok", 9), (7, 7, 31, 1, 76, 2, 42, 1))

    def test_equal_means_at_a_rounding_boundary_share_a_rank(self):
        # Both averages are 28.015, but DOUBLE addition can put them on opposite sides.
        self.db.execute("""
            UPDATE daily_weather SET temperature_mean_c = CASE
                WHEN city = 'phuket' THEN 28.015
                WHEN local_date = DATE '2025-09-09' THEN 28.105
                ELSE 28.0 END
            WHERE city IN ('bangkok', 'phuket')
        """)
        for city in ("bangkok", "phuket"):
            self.assertEqual(self.metrics(city, 9)[2:4], (Decimal("28.02"), 1))

    def test_incomplete_conditions_do_not_hide_a_complete_rain_total(self):
        self.db.execute("""
            UPDATE daily_weather SET observations_complete = false,
                   temperature_mean_c = NULL, humidity_mean_pct = NULL
            WHERE city = 'bangkok' AND local_date = DATE '2025-09-05'
        """)
        self.assertEqual(self.metrics("bangkok", 8), (6, 7, None, None, None, None, 35, 1))
        self.assertEqual(self.metrics("chiang-mai", 8), (7, 7, 27, 1, 80, 1, 0, 2))


class WeeklyCatalogTests(unittest.TestCase):
    def test_late_midnight_and_filtered_preview_preserve_the_full_comparison(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch("thai_weather.source.urlopen", side_effect=AssertionError("HTTP")))

        def add_day(offset):
            day = SAMPLE_DAY + timedelta(days=offset)
            for city, temp in [("bangkok", 32), ("phuket", 27.75)]:
                payload = json.loads((SAMPLES / f"{city}.json").read_bytes())
                payload["hourly"].update(
                    time=[f"{day}T{h:02d}:00" for h in range(24)],
                    temperature_2m=[temp] * 24,
                    precipitation=[offset] + [0] * 23,
                )
                with patch("thai_weather.bronze.download", return_value=json.dumps(payload).encode()):
                    ingest(root, city, day)
                build_hourly(root, city, day)

        for offset in range(7):
            add_day(offset)
        catalog = build_gold(root)
        query = """
            SELECT temperature_mean_c, temperature_rank, precipitation_days,
                   precipitation_total_mm, precipitation_rank
            FROM weekly_weather WHERE city = 'phuket' AND local_date = DATE '2025-09-07'
        """
        with duckdb.connect(str(catalog), read_only=True) as db:
            self.assertEqual(db.execute(query).fetchone(), (27.75, 2, 6, None, None))

        add_day(7)
        with duckdb.connect(str(catalog), read_only=True) as db:
            # Midnight readings for Sep 2 through Sep 8 contribute 1 + ... + 7 mm.
            self.assertEqual(db.execute(query).fetchone(), (27.75, 2, 7, 28, 1))

        out = StringIO()
        with redirect_stdout(out):
            code = main(["gold", "--weekly", "--data-dir", str(root),
                         "--date", "2025-09-07", "--city", "phuket"])
        self.assertEqual(code, 0)
        self.assertIn("weekly_weather", out.getvalue())
        self.assertIn("27.75", out.getvalue())
        self.assertNotIn("bangkok", out.getvalue())
        self.assertNotIn("2025-09-08", out.getvalue())
        self.assertNotIn("NULL", out.getvalue())
