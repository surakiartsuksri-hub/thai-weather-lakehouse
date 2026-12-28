import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import duckdb

from thai_weather.__main__ import main
from thai_weather.bronze import SAMPLE_DAY, SAMPLES, partition
from thai_weather.silver import build_hourly, hourly_path


class PipelineTests(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(tmp) / "reader's lake"
        self.logs = self.root / "runs"
        self.catalog = self.root / "gold" / "weather.duckdb"
        self.command = ["run", "--data-dir", str(self.root)]
        self.enterContext(patch("thai_weather.source.urlopen", side_effect=AssertionError("HTTP")))

    def attempt(self, *args, expected=0):
        previous = set(self.logs.glob("*.json"))
        out, err = StringIO(), StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main([*self.command, *args])
        self.assertEqual(code, expected, err.getvalue())
        self.assertEqual(bool(err.getvalue()), bool(expected))
        log, = set(self.logs.glob("*.json")) - previous
        self.assertIn(str(log), out.getvalue())
        record = json.loads(log.read_bytes())
        self.assertEqual(record["run_id"], log.stem)
        self.assertEqual(record["status"], "failed" if expected else "success")
        self.assertLessEqual(datetime.fromisoformat(record["started_at"]),
                             datetime.fromisoformat(record["finished_at"]))
        self.assertEqual([s["name"] for s in record["stages"]],
                         ["ingest", "transform", "audit", "publish"])
        for stage in record["stages"]:
            self.assertGreaterEqual(stage["elapsed_ms"], 0)
            self.assertLessEqual(stage["elapsed_ms"], record["elapsed_ms"])
        return record

    def rows(self, query):
        with duckdb.connect(str(self.catalog), read_only=True) as db:
            return db.execute(query).fetchall()

    def test_offline_run_publishes_views_and_snapshots_then_reuses_valid_inputs(self):
        report = self.attempt("--sample")
        self.assertTrue(report["sample"])
        self.assertEqual(report["city_days"], 3)
        stages = report["stages"]
        self.assertEqual([s["status"] for s in stages], ["success"] * 4)
        self.assertEqual(stages[0]["counts"], {"written": 3, "cached": 0, "failed": 0})
        self.assertEqual(stages[1]["counts"], {"written": 3, "reused": 0, "failed": 0})
        self.assertEqual(stages[2]["counts"], {"passed": 3, "verified_hours": 72, "failed": 0})
        self.assertEqual(stages[3]["counts"], {
            "changed_sources": 3, "changed_daily_rows": 3, "weekly_rows_written": 3, "failed": 0
        })
        self.assertEqual(self.rows("SELECT count(*) FROM silver_hourly"), [(72,)])
        for name in ("daily_weather", "weekly_weather"):
            self.assertEqual(self.rows(f"FROM {name} ORDER BY city"),
                             self.rows(f"FROM snapshot.{name} ORDER BY city"))

        with patch("thai_weather.pipeline.build_hourly", side_effect=AssertionError("rewrite")):
            retry = self.attempt("--sample")["stages"]
        self.assertEqual(retry[0]["counts"]["cached"], 3)
        self.assertEqual(retry[1]["counts"]["reused"], 3)
        self.assertEqual(retry[2]["counts"]["verified_hours"], 72)
        self.assertEqual(set(retry[3]["counts"].values()), {0})
        first = self.logs / (report["run_id"] + ".json")
        self.assertEqual(json.loads(first.read_bytes()), report)

    def test_failed_transform_skips_publication_then_repairs_only_one_partition(self):
        obstacle = hourly_path(self.root, "chiang-mai", SAMPLE_DAY).parent
        obstacle.parent.mkdir(parents=True)
        obstacle.touch()
        stages = self.attempt("--sample", expected=1)["stages"]
        self.assertEqual([s["status"] for s in stages], ["success", "failed", "skipped", "skipped"])
        self.assertEqual(stages[1]["counts"], {"written": 2, "reused": 0, "failed": 1})
        failure, = stages[1]["failures"]
        self.assertEqual((failure["city"], failure["date"]), ("chiang-mai", str(SAMPLE_DAY)))
        self.assertTrue(failure["message"])
        self.assertFalse(self.catalog.exists())

        obstacle.unlink()
        retry = self.attempt("--sample")["stages"]
        self.assertEqual(retry[0]["counts"]["cached"], 3)
        self.assertEqual(retry[1]["counts"], {"written": 1, "reused": 2, "failed": 0})
        self.assertEqual(self.rows("SELECT count(*) FROM snapshot.daily_weather"), [(3,)])

    def test_range_retry_downloads_only_the_missing_day(self):
        raw = (SAMPLES / "phuket.json").read_bytes()
        second = raw.replace(b"2025-09-01", b"2025-09-02")
        args = ["--start", "2025-09-01", "--end", "2025-09-02", "--city", "phuket"]
        downloads = [TimeoutError("offline"), second, raw]
        with patch("thai_weather.bronze.download", side_effect=downloads) as fetch:
            failed = self.attempt(*args, expected=1)
            self.assertEqual(failed["stages"][0]["failures"][0]["type"], "TimeoutError")
            self.assertFalse((self.root / "silver").exists())
            retry = self.attempt(*args)
            self.assertEqual(fetch.call_count, 3)
            self.assertEqual(fetch.call_args_list[0], fetch.call_args_list[2])
        self.assertEqual(retry["cities"], ["phuket"])
        self.assertEqual(retry["stages"][0]["counts"], {"written": 1, "cached": 1, "failed": 0})
        self.assertEqual(retry["stages"][2]["counts"]["verified_hours"], 48)
        self.assertEqual(self.rows("SELECT count(*) FROM snapshot.processed_sources"), [(2,)])

    def test_audit_rejects_bad_output_and_retry_rebuilds_invalid_silver(self):
        self.attempt("--sample", "--city", "bangkok")

        def corrupt(*args):
            build_hourly(*args).write_bytes(b"broken")

        with patch("thai_weather.pipeline.build_hourly", side_effect=corrupt):
            stages = self.attempt("--sample", expected=1)["stages"]
        self.assertEqual([s["status"] for s in stages], ["success", "success", "failed", "skipped"])
        self.assertEqual(stages[2]["counts"], {"passed": 1, "verified_hours": 24, "failed": 2})
        self.assertIn("Silver unreadable", stages[2]["failures"][0]["message"])
        self.assertEqual(self.rows("SELECT city FROM snapshot.daily_weather"), [("bangkok",)])
        retry = self.attempt("--sample")["stages"]
        self.assertEqual(retry[1]["counts"]["written"], 2)
        self.assertEqual(retry[3]["counts"]["changed_sources"], 2)

    def test_publish_failure_rolls_back_views_and_snapshot_then_retries(self):
        with patch("thai_weather.refresh._weekly", side_effect=duckdb.Error("write failed")):
            stages = self.attempt("--sample", expected=1)["stages"]
        self.assertEqual(stages[-1]["status"], "failed")
        self.assertEqual(stages[-1]["failures"][0]["message"], "write failed")
        self.assertEqual(self.rows("SELECT table_name FROM information_schema.tables"), [])
        retry = self.attempt("--sample")["stages"]
        self.assertEqual(retry[1]["counts"]["reused"], 3)
        self.assertEqual(retry[-1]["counts"]["changed_daily_rows"], 3)

    def test_single_city_run_cannot_publish_an_unverified_neighbor(self):
        self.attempt("--sample")
        snapshot = "FROM snapshot.daily_weather ORDER BY city"
        before = self.rows(snapshot)
        hourly_path(self.root, "phuket", SAMPLE_DAY).write_bytes(b"broken")
        report = self.attempt("--date", str(SAMPLE_DAY), "--city", "bangkok", expected=1)
        self.assertEqual(report["stages"][2]["counts"]["verified_hours"], 24)
        self.assertEqual(report["stages"][-1]["status"], "failed")
        self.assertEqual(self.rows(snapshot), before)
        repair = self.attempt("--date", str(SAMPLE_DAY), "--city", "phuket")
        self.assertEqual(repair["stages"][1]["counts"]["written"], 1)
        self.assertEqual(self.rows(snapshot), before)

    def test_corrupt_bronze_is_preserved_and_blocks_transform(self):
        self.attempt("--sample", "--city", "bangkok")
        raw = partition(self.root, "bangkok", SAMPLE_DAY) / "weather.json"
        raw.write_bytes(b"damaged")
        stages = self.attempt("--date", str(SAMPLE_DAY), "--city", "bangkok", expected=1)["stages"]
        self.assertIn("checksum", stages[0]["failures"][0]["message"])
        self.assertEqual(stages[1]["status"], "skipped")
        self.assertEqual(raw.read_bytes(), b"damaged")

    def test_missing_log_directory_access_stops_before_ingest(self):
        self.root.mkdir()
        self.logs.touch()
        err = StringIO()
        with redirect_stderr(err):
            self.assertEqual(main([*self.command, "--sample"]), 1)
        self.assertIn("Cannot record", err.getvalue())
        self.assertFalse((self.root / "bronze").exists())

    def test_invalid_dates_are_rejected_before_writing(self):
        for args in [
            [], ["--sample", "--date", "2025-09-01"], ["--sample", "--end", "2025-09-01"],
            ["--start", "2025-09-01"], ["--start", "2025-09-02", "--end", "2025-09-01"],
            ["--start", "2025-09-01", "--end", "2025-10-02"],
        ]:
            with (
                self.subTest(args=args),
                redirect_stderr(StringIO()),
                self.assertRaises(SystemExit) as err,
            ):
                main([*self.command, *args])
            self.assertEqual(err.exception.code, 2)
        self.assertFalse(self.root.exists())
