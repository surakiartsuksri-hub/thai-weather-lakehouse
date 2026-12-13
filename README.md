# Thai Weather Lakehouse

[![Pipeline tests](https://github.com/surakiartsuksri-hub/thai-weather-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/surakiartsuksri-hub/thai-weather-lakehouse/actions/workflows/ci.yml)

How do heat, humidity and rainfall vary across Bangkok, Chiang Mai and Phuket?
This project builds a local analytical dataset from hourly weather reanalysis. Each step
in the [roadmap](ROADMAP.md) adds a working capability with an offline test.

โปรเจกต์นี้รวบรวมข้อมูลอากาศรายชั่วโมงของกรุงเทพฯ เชียงใหม่ และภูเก็ต
ขั้นแรกเก็บข้อมูลต้นฉบับแยกตามเมืองและวันที่ จากนั้นใช้ DuckDB แปลงเป็น Parquet
โดยแต่ละแถวเก็บข้อมูลรายชั่วโมงของเมืองหนึ่งเมือง
หลังติดตั้งแพ็กเกจแล้ว ลองรันตามตัวอย่างด้านล่างได้แบบออฟไลน์
คำสั่งสุดท้ายจะแสดงข้อมูลทั้ง 3 เมือง ณ เวลา 14.00 น. ของไทย

## Try it in one minute

Run from the repository root with Python 3.12. Ingestion uses only the standard library.
For Silver and the full test suite, install DuckDB and time zone data once.
On Windows, the PowerShell commands below use the virtual environment directly.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m thai_weather ingest --sample
.\.venv\Scripts\python.exe -m thai_weather silver --date 2025-09-01
.\.venv\Scripts\python.exe examples/preview_hourly.py
```

On Linux or macOS, or with an activated virtual environment, use the following
commands. Create and activate the environment first if needed.

```shell
python -m pip install -r requirements.txt
python -m thai_weather ingest --sample
python -m thai_weather silver --date 2025-09-01
python examples/preview_hourly.py
```

The [preview query](examples/preview_hourly.py) counts all rows and distinct
city-hours before displaying the 14:00 readings. Try changing the hour to 0
to see the UTC date roll back to 31 August. Repeating both pipeline commands
keeps the same count. Run `python -m unittest discover -v` in the environment
to verify that behavior and check every measurement against the sample.

```text
72 rows, 72 unique city-hours
```

For a live run, choose a historical date at least a week in the past to allow
for ERA5 publication lag. Omit `--city` to load all cities.

```shell
python -m thai_weather ingest --date 2025-09-02 --city bangkok
python -m thai_weather silver --date 2025-09-02 --city bangkok
python -m thai_weather ingest --date 2025-09-02
python -m thai_weather silver --date 2025-09-02
```

Use `--data-dir other-data` to isolate a run. A sample and a live request
for the same city and day share a key within one data directory.

## What's in the sample?

The [three saved responses](examples/2025-09-01/) cover 1 September 2025 in
Thailand. These are grid estimates from ERA5. The table uses the lowest and
highest hourly readings, with local times for all tied peaks.

| City | Low (°C) | High (°C) | Peak time (UTC+7) | Mean humidity |
| --- | ---: | ---: | --- | ---: |
| Bangkok | 26.5 | 34.4 | 14:00 | 74.8% |
| Chiang Mai | 24.9 | 29.5 | 13:00, 16:00 | 86.5% |
| Phuket | 26.2 | 28.7 | 10:00 | 84.9% |

## Pipeline

```mermaid
flowchart LR
    A["Open-Meteo · ERA5"] --> C{"Validate"}
    B["Offline samples"] --> C
    C -->|Pass| D["Bronze · JSON + SHA-256"]
    C -->|Fail| E["Report city and date"]
    D -->|DuckDB| F["Silver · hourly Parquet"]
    F -. Planned .-> G["Gold · DuckDB SQL"]
```

### Bronze · Original responses

A partition holds the original response bytes and a manifest
with source URL, load mode, UTC ingestion time, row count, format version and SHA-256.

```text
data/bronze/city=bangkok/date=2025-09-01/
├── weather.json
└── manifest.json
```

- Each response must cover 00:00 through 23:00 in Asia/Bangkok exactly once,
  in order. The returned model grid must be within 0.25° of the requested
  coordinates on each axis.
- Temperature (°C), relative humidity (%) and precipitation (mm) must have
  24 finite values each. Humidity must be in [0, 100] and precipitation
  must be nonnegative. A null fails the partition.
- Temperature and humidity describe an instant. Precipitation describes the
  **preceding hour**. A local day's total needs the next midnight reading.
- A staged directory is renamed into place after validation and both writes.
  On a partial failure, successful cities stay available and the command exits
  with status 1. Run the same command again to resume.
- A checksum failure leaves the original files untouched. Inspect the affected
  partition, move it aside, then rerun. For an independent refresh, use
  a separate data directory.

### Silver · Hourly observations

The [Silver transform](thai_weather/silver.py) checks the Bronze checksum and
data contract before expanding the four aligned arrays into 24 rows. It never
calls the API. Use the same `--data-dir`, `--date` and city selection as Bronze.
The sample date is 2025-09-01.

```text
data/silver/city=bangkok/date=2025-09-01/hourly.parquet
```

| Physical column | DuckDB type | Meaning |
| --- | --- | --- |
| `city` | VARCHAR | City slug, also present in the directory name |
| `observed_at_local` | TIMESTAMP | Local clock time in Asia/Bangkok |
| `observed_at_utc` | TIMESTAMPTZ | Absolute instant. Set the session time zone to UTC for UTC display |
| `temperature_2m_c` | DOUBLE | Temperature at 2 m in °C |
| `relative_humidity_2m_pct` | DOUBLE | Relative humidity at 2 m in percent |
| `precipitation_1h_mm` | DOUBLE | Millimeters accumulated over the preceding hour |
| `source_sha256` | VARCHAR | SHA-256 of the exact Bronze response bytes |
| `source_url` | VARCHAR | Original archive query including location, model and day |

The key is `(city, observed_at_utc)`. The directory date follows the local
calendar. DuckDB can infer the extra `date` column from the partition path.
Each run writes a new Zstandard-compressed file to a staging directory, then
atomically replaces the previous city-day file. A missing or corrupt input
leaves that city's last successful output in place and returns a nonzero status.
Fix the Bronze input and rerun Silver before using that output.

## Data and attribution

Weather data by [Open-Meteo](https://open-meteo.com/), using ECMWF ERA5 via the
[Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api).
The example files are unmodified API responses. The summary above is derived
from them. Data are available under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
The [free API terms](https://open-meteo.com/en/terms) apply to non-commercial use.
