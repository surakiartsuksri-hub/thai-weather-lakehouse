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
from thai_weather.bronze import SAMPLE_DAY, SAMPLES, identity, partition
from thai_weather.gold import build_gold
from thai_weather.refresh import RefreshResult, refresh
from thai_weather.silver import build_hourly, hourly_path


class RefreshTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(temp) / "reader's lake"
        self.catalog = self.root / "gold" / "weather.duckdb"
        self.enterContext(patch("thai_weather.source.urlopen", side_effect=AssertionError("HTTP")))

    def put(self, number, city="bangkok", *, temp=26, midnight=1, silver=True):
        day = SAMPLE_DAY + timedelta(days=number - 1)
        payload = json.loads((SAMPLES / f"{city}.json").read_bytes())
        payload["hourly"].update(
            time=[f"{day}T{h:02d}:00" for h in range(24)],
            temperature_2m=[temp] * 24,
            precipitation=[midnight] + [0] * 23,
        )
        raw = json.dumps(payload).encode()
        folder = partition(self.root, city, day)
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "weather.json").write_bytes(raw)
        (folder / "manifest.json").write_text(json.dumps(identity(raw, city, day)), encoding="utf-8")
        if silver:
            build_hourly(self.root, city, day)

    def cli(self, *args):
        out, err = StringIO(), StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main(["refresh", "--data-dir", str(self.root), *args])
        return code, out.getvalue(), err.getvalue()

    def rows(self, query):
        with duckdb.connect(str(self.catalog), read_only=True) as db:
            return db.execute(query).fetchall()

    def snapshot(self):
        return {
            table: self.rows(f"FROM snapshot.{table} ORDER BY city, local_date")
            for table in ("processed_sources", "daily_weather", "weekly_weather")
        }

    def assert_matches_full(self):
        incremental = self.snapshot()
        build_gold(self.root)
        for model in ("daily_weather", "weekly_weather"):
            self.assertEqual(incremental[model], self.rows(f"FROM {model} ORDER BY city, local_date"))
        refresh(self.root, full=True)
        self.assertEqual(incremental, self.snapshot())

    def test_replay_skips_transforms_and_keeps_live_views(self):
        self.put(1)
        build_gold(self.root)
        self.assertEqual(refresh(self.root), RefreshResult(1, 1, 1))
        with patch("thai_weather.refresh._daily", side_effect=AssertionError("unexpected rebuild")):
            code, out, err = self.cli()
        self.assertEqual(code, 0, err)
        self.assertIn("0 changed sources, 0 changed daily rows, 0 weekly rows written", out)
        self.put(2)
        self.assertEqual(self.rows("SELECT count(*) FROM daily_weather"), [(2,)])
        self.assertEqual(self.rows("SELECT count(*) FROM snapshot.daily_weather"), [(1,)])
        self.assertEqual(self.cli("--full")[0], 0)
        self.assertEqual(self.rows("SELECT count(*) FROM snapshot.daily_weather"), [(2,)])

    def test_late_partition_and_correction_match_full_rebuild_and_rerank_peers(self):
        for day in range(1, 17):
            self.put(day, "phuket", temp=27)
            if day != 8:
                self.put(day)
        self.assertEqual(refresh(self.root), RefreshResult(31, 31, 31))
        self.assertEqual(self.rows("""
            SELECT precipitation_total_mm FROM snapshot.daily_weather
            WHERE city = 'bangkok' AND local_date = DATE '2025-09-07'
        """), [(None,)])

        # Sep 8 completes Sep 7 rain. Both cities need ranks on Sep 7 through 14.
        self.put(8)
        self.assertEqual(refresh(self.root), RefreshResult(1, 2, 16))
        self.assert_matches_full()
        ranks = """
            SELECT temperature_rank, precipitation_rank FROM snapshot.weekly_weather
            WHERE city = 'phuket' AND local_date BETWEEN DATE '2025-09-07' AND DATE '2025-09-15'
            ORDER BY local_date
        """
        self.assertEqual(self.rows(ranks), [(1, 1)] * 9)
        self.put(8, temp=40, midnight=8)
        self.assertEqual(refresh(self.root), RefreshResult(1, 2, 16))
        self.assertEqual(self.rows(ranks), [(1, 2)] + [(2, 2)] * 6 + [(2, 1), (1, 1)])
        self.assert_matches_full()

        # A temperature-only correction cannot reach back into Sep 7.
        self.put(8, temp=30, midnight=8)
        self.assertEqual(refresh(self.root), RefreshResult(1, 1, 14))
        self.assert_matches_full()

    def test_stale_silver_and_invalid_bronze_leave_snapshot_intact(self):
        self.put(1)
        refresh(self.root)
        before = self.snapshot()
        self.put(1, temp=30, silver=False)
        code, _, err = self.cli()
        self.assertEqual(code, 1)
        self.assertIn("stale source checksum", err)
        self.assertEqual(self.snapshot(), before)
        (partition(self.root, "bangkok", SAMPLE_DAY) / "weather.json").write_bytes(b"bad")
        self.assertEqual(self.cli("--full")[0], 1)
        self.assertEqual(self.snapshot(), before)
        self.put(1, temp=30)
        self.assertEqual(refresh(self.root), RefreshResult(1, 1, 1))

    def test_changed_parquet_with_unchanged_source_is_checked(self):
        self.put(1)
        refresh(self.root)
        before = self.snapshot()
        hourly_path(self.root, "bangkok", SAMPLE_DAY).write_bytes(b"corrupt")
        self.assertEqual(self.cli()[0], 1)
        self.assertEqual(self.snapshot(), before)

    def test_first_midnight_changes_source_hash_but_no_published_day(self):
        self.put(1)
        refresh(self.root)
        before = self.snapshot()
        self.put(1, midnight=8)
        self.assertEqual(refresh(self.root), RefreshResult(1, 0, 0))
        after = self.snapshot()
        self.assertNotEqual(before["processed_sources"], after["processed_sources"])
        self.assertEqual(before["daily_weather"], after["daily_weather"])
        self.assertEqual(before["weekly_weather"], after["weekly_weather"])
        self.assertEqual(refresh(self.root), RefreshResult(0, 0, 0))

    def test_failed_weekly_write_rolls_back_daily_and_hashes_then_retries(self):
        self.put(1)
        refresh(self.root)
        before = self.snapshot()
        self.put(2)
        with patch("thai_weather.refresh._weekly", side_effect=duckdb.Error("write failed")):
            self.assertEqual(self.cli()[0], 1)
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(refresh(self.root), RefreshResult(1, 2, 2))
        self.assert_matches_full()

    def test_only_paired_removal_retracts_rows_and_dependent_totals(self):
        self.put(1)
        self.put(2)
        refresh(self.root)
        before = self.snapshot()
        key = self.root, "bangkok", SAMPLE_DAY + timedelta(days=1)
        partition(*key).rename(self.root / "held-bronze")
        self.assertEqual(self.cli()[0], 1)
        self.assertEqual(self.snapshot(), before)
        hourly_path(*key).parent.rename(self.root / "held-silver")
        self.assertEqual(refresh(self.root), RefreshResult(1, 2, 1))
        self.assert_matches_full()

    def test_empty_directory_fails_without_creating_a_catalog(self):
        code, _, err = self.cli()
        self.assertEqual(code, 1)
        self.assertIn("No input partitions", err)
        self.assertFalse(self.catalog.exists())

    def test_removing_an_isolated_date_needs_no_neighbor_files(self):
        self.put(1)
        self.put(15)
        refresh(self.root)
        key = self.root, "bangkok", SAMPLE_DAY
        partition(*key).rename(self.root / "held-bronze")
        hourly_path(*key).parent.rename(self.root / "held-silver")
        self.assertEqual(refresh(self.root), RefreshResult(1, 1, 0))
        self.assert_matches_full()
