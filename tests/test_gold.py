import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import date, datetime, timedelta
from io import StringIO
from pathlib import Path
from statistics import mean
from unittest.mock import patch

import duckdb

from thai_weather.__main__ import main
from thai_weather.bronze import SAMPLE_DAY, SAMPLES, ingest
from thai_weather.gold import DAILY_SQL, build_gold
from thai_weather.silver import build_hourly
from thai_weather.source import CITIES


class DailyWeatherTests(unittest.TestCase):
    def setUp(self):
        self.db = self.enterContext(duckdb.connect())
        self.db.execute("""
            CREATE TABLE silver_hourly (
                city VARCHAR, observed_at_local TIMESTAMP, temperature_2m_c DOUBLE,
                relative_humidity_2m_pct DOUBLE, precipitation_1h_mm DOUBLE
            )
        """)
        self.db.execute(DAILY_SQL.read_text(encoding="utf-8"))
        self.start = datetime(2025, 12, 31)
        # The first 100 mm belongs to the previous day. Hours 01-23 contribute 23 mm.
        self.db.executemany(
            "INSERT INTO silver_hourly VALUES ('bangkok', ?, ?, ?, ?)",
            [
                (self.start + timedelta(hours=h), 10 + h, 40 + h, 100 if h == 0 else 1)
                for h in range(24)
            ],
        )

    def add_reading(self, hour=24, city="bangkok", rain=2.5):
        self.db.execute(
            "INSERT INTO silver_hourly VALUES (?, ?, 50, 99, ?)",
            [city, self.start + timedelta(hours=hour), rain],
        )

    def precipitation(self):
        return self.db.execute("""
            SELECT precipitation_hours, precipitation_complete, precipitation_total_mm
            FROM daily_weather
            WHERE city = 'bangkok' AND local_date = DATE '2025-12-31'
        """).fetchall()[0]

    def test_next_midnight_only_contributes_precipitation_across_year_boundary(self):
        self.add_reading()
        self.assertEqual(self.precipitation(), (24, True, 25.5))
        rows = self.db.execute("""
            SELECT local_date, observation_hours, observations_complete,
                   temperature_min_c, temperature_mean_c, temperature_max_c, humidity_mean_pct
            FROM daily_weather ORDER BY local_date
        """).fetchall()
        self.assertEqual(rows, [
            (date(2025, 12, 31), 24, True, 10, 21.5, 33, 51.5),
            (date(2026, 1, 1), 1, False, None, None, None, None),
        ])

    def test_missing_midnight_never_borrows_from_another_city_or_later_hour(self):
        self.add_reading(city="phuket")
        self.add_reading(hour=25)
        self.assertEqual(self.precipitation(), (23, False, None))

    def test_dry_day_is_distinct_from_incomplete_data(self):
        self.db.execute("UPDATE silver_hourly SET precipitation_1h_mm = 0")
        self.assertEqual(self.precipitation(), (23, False, None))
        self.add_reading(rain=0)
        self.assertEqual(self.precipitation(), (24, True, 0))

    def test_duplicate_hour_cannot_fill_a_gap(self):
        self.add_reading()
        self.db.execute("""
            UPDATE silver_hourly SET observed_at_local = TIMESTAMP '2025-12-31 02:00'
            WHERE hour(observed_at_local) = 1
        """)
        self.assertEqual(self.precipitation(), (23, False, None))

    def test_extra_midnight_does_not_inflate_the_total(self):
        self.add_reading()
        self.add_reading()
        self.assertEqual(self.precipitation(), (24, False, None))

    def test_null_reading_cannot_turn_into_a_partial_sum(self):
        self.add_reading()
        self.db.execute("""
            UPDATE silver_hourly SET precipitation_1h_mm = NULL
            WHERE hour(observed_at_local) = 12
        """)
        self.assertEqual(self.precipitation(), (23, False, None))


class GoldCatalogTests(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(tmp) / "reader's data"
        self.enterContext(patch("thai_weather.source.urlopen", side_effect=AssertionError("HTTP")))

    def build_sample(self, city):
        ingest(self.root, city, SAMPLE_DAY, sample=True)
        build_hourly(self.root, city, SAMPLE_DAY)

    def test_sample_view_is_persistent_and_repeatable(self):
        for city in CITIES:
            self.build_sample(city)
        catalog = build_gold(self.root)
        self.assertEqual(build_gold(self.root), catalog)
        with duckdb.connect(str(catalog), read_only=True) as db:
            rows = db.execute("""
                SELECT city, local_date, temperature_min_c, temperature_mean_c,
                       temperature_max_c, humidity_mean_pct, precipitation_hours,
                       precipitation_complete, precipitation_total_mm
                FROM daily_weather ORDER BY city
            """).fetchall()
        self.assertEqual([row[0] for row in rows], sorted(CITIES))
        for city, day, low, avg, high, rh, hours, complete, total in rows:
            sample = json.loads((SAMPLES / f"{city}.json").read_bytes())["hourly"]
            temps = sample["temperature_2m"]
            self.assertEqual((day, low, high), (SAMPLE_DAY, min(temps), max(temps)))
            self.assertAlmostEqual(avg, mean(temps))
            self.assertAlmostEqual(rh, mean(sample["relative_humidity_2m"]))
            self.assertEqual((hours, complete, total), (23, False, None))

    def test_new_partition_completes_previous_day_even_in_filtered_preview(self):
        self.build_sample("bangkok")
        catalog = build_gold(self.root)
        data = json.loads((SAMPLES / "bangkok.json").read_bytes())
        day = SAMPLE_DAY + timedelta(days=1)
        data["hourly"]["time"] = [f"{day}T{h:02d}:00" for h in range(24)]
        data["hourly"]["precipitation"][0] = 5
        with patch("thai_weather.bronze.download", return_value=json.dumps(data).encode()):
            ingest(self.root, "bangkok", day)
        build_hourly(self.root, "bangkok", day)
        self.build_sample("phuket")
        with duckdb.connect(str(catalog), read_only=True) as db:
            total = db.execute("""
                SELECT precipitation_total_mm FROM daily_weather
                WHERE city = 'bangkok' AND local_date = ?
            """, [SAMPLE_DAY]).fetchall()[0][0]
        self.assertAlmostEqual(total, sum(data["hourly"]["precipitation"][1:]) + 5)
        out = StringIO()
        with redirect_stdout(out):
            code = main(["gold", "--data-dir", str(self.root), "--city", "bangkok",
                         "--date", str(SAMPLE_DAY)])
        self.assertEqual(code, 0)
        self.assertIn("bangkok", out.getvalue())
        self.assertNotIn("phuket", out.getvalue())
        self.assertNotIn(str(day), out.getvalue())
        self.assertNotIn("NULL", out.getvalue())
        with duckdb.connect(str(catalog), read_only=True) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM daily_weather").fetchall(), [(3,)])

    def test_missing_silver_exits_without_creating_a_catalog(self):
        err = StringIO()
        with redirect_stderr(err):
            code = main(["gold", "--data-dir", str(self.root)])
        self.assertEqual(code, 1)
        self.assertIn("No Silver files", err.getvalue())
        self.assertFalse(self.root.exists())
