# Thai Weather Lakehouse

[![Pipeline tests](https://github.com/surakiartsuksri-hub/thai-weather-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/surakiartsuksri-hub/thai-weather-lakehouse/actions/workflows/ci.yml)

How do heat, humidity and rainfall vary across Bangkok, Chiang Mai and Phuket?
This project builds a local analytical dataset from hourly weather reanalysis. Each step
in the [roadmap](ROADMAP.md) adds a working capability with an offline test.

โปรเจกต์นี้รวบรวมข้อมูลอากาศรายชั่วโมงของกรุงเทพฯ เชียงใหม่ และภูเก็ต
ขั้นแรกเก็บข้อมูลต้นฉบับแยกตามเมืองและวันที่ ตรวจความครบถ้วน และรันซ้ำได้โดยไม่โหลดซ้ำ
ลองใช้ `--sample` ได้ทันทีโดยไม่ต้องต่ออินเทอร์เน็ต

## Try it in one minute

Run from the repository root with Python 3.12. Ingestion uses only the standard library.

```shell
python -m thai_weather ingest --sample
python -m thai_weather ingest --sample
python -m unittest discover -v
```

The first pass writes three partitions with 72 city-hours in total. The second
checks the saved bytes and data contract, then reports the cache hits.

```text
2025-09-01  bangkok       cached   24 hours
2025-09-01  chiang-mai    cached   24 hours
2025-09-01  phuket        cached   24 hours
```

For a live run, choose a historical date at least a week in the past to allow
for ERA5 publication lag. Omit `--city` to load all cities.

```shell
python -m thai_weather ingest --date 2025-09-02 --city bangkok
python -m thai_weather ingest --date 2025-09-02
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
    D -. Planned .-> F["Silver · hourly Parquet"]
    F -. Planned .-> G["Gold · DuckDB SQL"]
```

**Bronze is ready.** A partition holds the original response bytes and a manifest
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

## Data and attribution

Weather data by [Open-Meteo](https://open-meteo.com/), using ECMWF ERA5 via the
[Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api).
The example files are unmodified API responses. The summary above is derived
from them. Data are available under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
The [free API terms](https://open-meteo.com/en/terms) apply to non-commercial use.
