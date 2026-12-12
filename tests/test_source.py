import json
import unittest
from io import BytesIO
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

from thai_weather.bronze import SAMPLE_DAY, SAMPLES
from thai_weather.source import CITIES, archive_url, download, validate

BANGKOK = (SAMPLES / "bangkok.json").read_bytes()


class SourceTests(unittest.TestCase):
    def test_request_uses_one_bangkok_day_and_fixed_model(self):
        query = parse_qs(urlsplit(archive_url("bangkok", SAMPLE_DAY)).query)
        self.assertEqual(query["start_date"], ["2025-09-01"])
        self.assertEqual(query["end_date"], query["start_date"])
        self.assertEqual(query["timezone"], ["Asia/Bangkok"])
        self.assertEqual(query["models"], ["era5"])

    def test_example_responses_have_72_city_hours(self):
        rows = 0
        for city in CITIES:
            series = validate((SAMPLES / f"{city}.json").read_bytes(), city, SAMPLE_DAY)
            rows += len(series["time"])
        self.assertEqual(rows, 72)

    def test_invalid_payloads_are_rejected(self):
        cases = [
            ("wrong timezone", lambda p: p.update(timezone="GMT")),
            ("wrong offset", lambda p: p.update(utc_offset_seconds=0)),
            ("wrong grid cell", lambda p: p.update(latitude=18.75)),
            ("wrong unit", lambda p: p["hourly_units"].update(temperature_2m="°F")),
            ("missing column", lambda p: p["hourly"].pop("precipitation")),
            ("short column", lambda p: p["hourly"]["temperature_2m"].pop()),
        ]
        for label, change in cases:
            with self.subTest(case=label):
                payload = json.loads(BANGKOK)
                change(payload)
                with self.assertRaises(ValueError):
                    validate(json.dumps(payload).encode(), "bangkok", SAMPLE_DAY)

    def test_hourly_values_are_checked(self):
        cases = [
            ("temperature_2m", None),
            ("temperature_2m", True),
            ("temperature_2m", float("nan")),
            ("precipitation", -1),
            ("relative_humidity_2m", 101),
            ("time", "2025-09-01T00:00"),  # Duplicate midnight at 01:00.
        ]
        for column, value in cases:
            with self.subTest(column=column, value=value):
                payload = json.loads(BANGKOK)
                payload["hourly"][column][1] = value
                with self.assertRaises(ValueError):
                    validate(json.dumps(payload).encode(), "bangkok", SAMPLE_DAY)

    @patch("thai_weather.source.time.sleep")
    @patch("thai_weather.source.urlopen")
    def test_transient_failures_are_retried(self, request, sleep):
        unavailable = HTTPError("https://example.org", 503, "unavailable", {}, None)
        request.side_effect = [unavailable, TimeoutError(), BytesIO(BANGKOK)]
        self.assertEqual(download("https://example.org"), BANGKOK)
        self.assertEqual(request.call_count, 3)
        self.assertEqual(sleep.call_count, 2)

    @patch("thai_weather.source.urlopen")
    def test_bad_request_fails_immediately(self, request):
        request.side_effect = HTTPError("https://example.org", 400, "invalid", {}, None)
        with self.assertRaises(HTTPError):
            download("https://example.org")
        request.assert_called_once()
