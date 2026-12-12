import hashlib
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from thai_weather.__main__ import main
from thai_weather.bronze import SAMPLE_DAY, SAMPLES, ingest, partition, read_partition


class BronzeTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.key = (self.root, "bangkok", SAMPLE_DAY)
        self.target = partition(*self.key)
        self.raw = (SAMPLES / "bangkok.json").read_bytes()

    @patch("thai_weather.bronze.download")
    def test_offline_sample_preserves_bytes_and_provenance(self, fetch):
        self.assertEqual(ingest(*self.key, sample=True), "written")
        fetch.assert_not_called()
        self.assertEqual((self.target / "weather.json").read_bytes(), self.raw)
        manifest = json.loads((self.target / "manifest.json").read_bytes())
        self.assertEqual(manifest["sha256"], hashlib.sha256(self.raw).hexdigest())
        self.assertEqual(manifest["mode"], "sample")
        self.assertEqual(manifest["hours"], 24)
        self.assertEqual(read_partition(*self.key)["temperature_2m"][0], 27.8)

    @patch("thai_weather.bronze.download")
    def test_repeat_run_keeps_original_manifest_and_does_not_download(self, fetch):
        fetch.return_value = self.raw
        self.assertEqual(ingest(*self.key), "written")
        manifest = self.target / "manifest.json"
        first = manifest.read_bytes()
        self.assertEqual(ingest(*self.key), "cached")
        self.assertEqual(manifest.read_bytes(), first)
        fetch.assert_called_once()

    @patch("thai_weather.bronze.download", return_value=b'{"hourly": {}}')
    def test_bad_response_never_appears_as_a_partition(self, fetch):
        with self.assertRaises(ValueError):
            ingest(*self.key)
        self.assertFalse(self.target.exists())

    def test_failed_write_leaves_no_partial_partition(self):
        with patch.object(Path, "write_text", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                ingest(*self.key, sample=True)
        self.assertEqual(list(self.target.parent.iterdir()), [])

    def test_corrupt_cache_is_reported_and_kept_for_inspection(self):
        ingest(*self.key, sample=True)
        tampered = self.raw + b" "
        path = self.target / "weather.json"
        path.write_bytes(tampered)
        with self.assertRaisesRegex(ValueError, "checksum"):
            ingest(*self.key, sample=True)
        self.assertEqual(path.read_bytes(), tampered)

    @patch("thai_weather.bronze.download")
    def test_partial_failure_is_resumable_and_returns_nonzero(self, fetch):
        fetch.side_effect = [
            self.raw,
            TimeoutError("offline"),
            (SAMPLES / "phuket.json").read_bytes(),
            (SAMPLES / "chiang-mai.json").read_bytes(),
        ]
        args = ["ingest", "--date", str(SAMPLE_DAY), "--data-dir", str(self.root)]
        out, errors = StringIO(), StringIO()
        with redirect_stdout(out), redirect_stderr(errors):
            self.assertEqual(main(args), 1)
            self.assertIn("chiang-mai", errors.getvalue())
            self.assertEqual(main(args), 0)
        self.assertEqual(fetch.call_count, 4)
        self.assertEqual(out.getvalue().count("cached"), 2)
        self.assertEqual(len(list(self.root.rglob("weather.json"))), 3)
