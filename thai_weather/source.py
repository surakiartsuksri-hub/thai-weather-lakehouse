"""Fetch and verify one local day of Open-Meteo ERA5 data."""

import json
import math
import time
from datetime import date
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

ARCHIVE = "https://archive-api.open-meteo.com/v1/archive"
CITIES = {
    "bangkok": (13.7563, 100.5018),
    "chiang-mai": (18.7883, 98.9853),
    "phuket": (7.8804, 98.3923),
}
UNITS = {"temperature_2m": "°C", "relative_humidity_2m": "%", "precipitation": "mm"}
TIMEZONE = "Asia/Bangkok"
MAX_ATTEMPTS = 3


def archive_url(city: str, day: date) -> str:
    lat, lon = CITIES[city]
    params = {
        "latitude": lat,
        "longitude": lon,
        "start_date": day.isoformat(),
        "end_date": day.isoformat(),
        "hourly": ",".join(UNITS),
        "timezone": TIMEZONE,
        "models": "era5",
    }
    return f"{ARCHIVE}?{urlencode(params)}"


def download(url: str) -> bytes:
    """Retry transient network and server errors at most twice."""
    for attempt in range(MAX_ATTEMPTS):
        try:
            with urlopen(url, timeout=20) as response:
                return response.read()
        except HTTPError as exc:
            if exc.code not in {429, 500, 502, 503, 504} or attempt == MAX_ATTEMPTS - 1:
                raise
        except (URLError, TimeoutError):
            if attempt == MAX_ATTEMPTS - 1:
                raise
        time.sleep(2**attempt)
    raise AssertionError("unreachable")


def is_number(value: object) -> bool:
    return type(value) in (int, float) and math.isfinite(value)


def validate(raw: bytes, city: str, day: date) -> dict:
    payload = json.loads(raw)
    if not isinstance(payload, dict) or payload.get("error"):
        raise ValueError("expected an archive response")
    if payload.get("timezone") != TIMEZONE or payload.get("utc_offset_seconds") != 25200:
        raise ValueError("expected Asia/Bangkok (UTC+07:00)")

    # The model returns grid coordinates, not the requested city center.
    for key, expected in zip(("latitude", "longitude"), CITIES[city]):
        actual = payload.get(key)
        if not is_number(actual) or abs(actual - expected) > 0.25:
            raise ValueError(f"unexpected {key} for {city}")

    units = payload.get("hourly_units")
    hourly = payload.get("hourly")
    if not isinstance(units, dict) or not isinstance(hourly, dict):
        raise ValueError("missing hourly data or units")
    times = [f"{day.isoformat()}T{hour:02d}:00" for hour in range(24)]
    stamps = hourly.get("time")
    if isinstance(stamps, list) and all(isinstance(t, str) for t in stamps):
        if len(set(stamps)) != len(stamps):
            raise ValueError("duplicate local hour in hourly.time")
    if units.get("time") != "iso8601" or stamps != times:
        raise ValueError(f"expected 24 ordered local hours on {day}")

    for metric, unit in UNITS.items():
        if units.get(metric) != unit:
            raise ValueError(f"bad unit for {metric}: expected {unit}, got {units.get(metric)!r}")
        values = hourly.get(metric)
        if not isinstance(values, list) or len(values) != len(times):
            raise ValueError(f"expected 24 values for {metric}")
        for stamp, value in zip(times, values):
            if not is_number(value):
                raise ValueError(f"missing or invalid {metric} at {stamp}")
            if metric == "relative_humidity_2m" and not 0 <= value <= 100:
                raise ValueError(f"humidity outside 0..100 at {stamp}")
            if metric == "precipitation" and value < 0:
                raise ValueError(f"negative precipitation at {stamp}")
    return hourly
