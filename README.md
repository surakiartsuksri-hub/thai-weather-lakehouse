# Thai Weather Lakehouse

[![Pipeline tests](https://github.com/surakiartsuksri-hub/thai-weather-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/surakiartsuksri-hub/thai-weather-lakehouse/actions/workflows/ci.yml)

[**Offline demo · ดูผลและลองรัน**](docs/demo.md) · [Architecture](#pipeline) ·
[Recovery](#restart-after-a-failure) · [Roadmap](ROADMAP.md)

This local pipeline compares heat, humidity and rainfall across Bangkok, Chiang Mai
and Phuket. Python validates hourly ERA5 responses from Open-Meteo. DuckDB queries
the Parquet files and publishes daily and seven-day comparisons for a Thai HTML report.

On 1 September 2025, Bangkok averaged **30.08 °C**, 3.27 °C warmer than Chiang Mai.
All three cities had 24 temperature readings. The sample covers just 23 rainfall
intervals per city, so the report leaves rainfall totals unknown.

ลองดู[ผลเปรียบเทียบทั้ง 3 เมืองและคำสั่ง SQL](docs/demo.md) จากข้อมูลรายชั่วโมงรวม 72 แถว
หลังติดตั้งแพ็กเกจแล้ว รัน `python -m examples.verify_demo` เพื่อทดสอบแบบออฟไลน์สองรอบ
ระบบตรวจข้อมูลซ้ำ ผลสรุป และความเหมือนกันของไฟล์รายงาน แล้วลบไฟล์ชั่วคราว
ถ้าต้องการเก็บรายงานไว้เปิดอ่าน ให้ทำตามขั้นตอนด้านล่าง

## Try it in one minute

Run from the repository root with Python 3.12. Ingestion uses only the standard library.
For Silver, Gold, the audit and the full test suite, install DuckDB and time zone data once.
On Windows, the PowerShell commands below use the virtual environment directly.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m thai_weather run --sample
.\.venv\Scripts\python.exe -m thai_weather report --date 2025-09-01
.\.venv\Scripts\python.exe examples/preview_hourly.py
.\.venv\Scripts\python.exe -m thai_weather gold --date 2025-09-01
```

On Linux or macOS, or with an activated virtual environment, use the following
commands. Create and activate the environment first if needed.

```shell
python -m pip install -r requirements.txt
python -m thai_weather run --sample
python -m thai_weather report --date 2025-09-01
python examples/preview_hourly.py
python -m thai_weather gold --date 2025-09-01
```

Open **`data/reports/weather-2025-09-01.html`** in a browser. Inspect the
stage timings and counts in `data/runs/`. The last two commands preview
hourly readings and daily summaries.

The [preview query](examples/preview_hourly.py) counts all rows and distinct
city-hours before displaying the 14:00 readings. Try changing the hour to 0
to see the UTC date roll back to 31 August. Repeating the pipeline commands
keeps the same count. Run `python -m unittest discover -v` in the environment
to verify that behavior and check every measurement against the sample.

```text
72 rows, 72 unique city-hours
```

## Open the offline weather report

เปิดไฟล์ HTML แล้วเลือก **รายวัน** หรือ **ย้อนหลัง 7 วัน** เพื่อเปรียบเทียบ
อุณหภูมิ ความชื้น และปริมาณฝนของทั้ง 3 เมือง บนมือถือเลื่อนตารางไปทางขวาเพื่อดูจำนวน
ชั่วโมงหรือวันที่มีข้อมูลครบ ตัวอย่างวันเดียวมีข้อมูลฝน 23 จาก 24 ชั่วโมง
จึงแสดงขีด (—) ส่วนค่า 0.00 มม. หมายถึงมีข้อมูลครบและไม่มีฝน

Open `data/reports/weather-2025-09-01.html` after the quick start. The file
contains both charts and tables, including coverage counts and weekly ranks.
You can copy it to another device and open it offline without Python, a web
server or JavaScript. Only following the attribution links requires internet.

The [report command](thai_weather/report.py) reads the last successful
`run` or `refresh` snapshot in DuckDB. It never reads live Silver files.
Omit `--date` for the latest published local date. A requested date with no
observations returns an error. Repeating a successful export replaces just
that date's file under `<data-dir>/reports/`.

For a full week ending 7 September, fetch eight days from the archive once.
The reading at midnight on 8 September completes the seventh day's rain.
The export itself works offline.

```shell
python -m thai_weather run --start 2025-09-01 --end 2025-09-08 --data-dir data/weekly-demo
python -m thai_weather report --date 2025-09-07 --data-dir data/weekly-demo
```

Open `data/weekly-demo/reports/weather-2025-09-07.html` and choose
**ย้อนหลัง 7 วัน**. A metric needs seven complete days to receive a rank.
The one-day sample leaves those metrics blank (—).

## Run and observe the pipeline

The [pipeline](thai_weather/pipeline.py) processes all three cities by default.
For a live run, choose a date at least a week in the past to allow for ERA5
publication lag. Choose one date or up to 31 consecutive local dates. Include
the next day when you need the last midnight precipitation reading.

```shell
python -m thai_weather run --date 2025-09-02 --city bangkok
python -m thai_weather run --start 2025-09-01 --end 2025-09-08 --data-dir data/weekly-demo
```

| Stage | What to look for in the run log |
| --- | --- |
| `ingest` | Count of newly written and validated cached Bronze responses. The offline sample covers 1 September 2025. |
| `transform` | Count of written and reused Silver files. A file is reused only if it passes the checks against Bronze. |
| `audit` | City-days that passed and the total number of verified hourly rows. The sample has 3 city-days and 72 rows. |
| `publish` | Changed source files by city-day, changed daily rows and weekly rows written by the [incremental refresh](#refresh-only-affected-dates). |

The first three stages cover the selected dates and cities. Publication checks
the **whole data directory** because rainfall and rankings depend on other
partitions. It commits the live view definitions and snapshot updates in one
transaction in `data/gold/weather.duckdb`. Read `snapshot.daily_weather` and
`snapshot.weekly_weather` for the last successful publication. Live views
read current Silver files, including files written during a later failed run.

Each attempt prints its own JSON path under `data/runs/`. The log records the
selection, UTC start and finish times, overall status, and each stage's
`elapsed_ms`, `counts` and `failures`. A partition failure includes its city
and date. A hard interruption can leave the active stage marked `running`.
To inspect the latest attempt in PowerShell, use

```powershell
$latest = Get-ChildItem .\data\runs\*.json | Sort-Object Name -Descending | Select-Object -First 1
$run = Get-Content -LiteralPath $latest.FullName -Raw | ConvertFrom-Json
$run.stages | Format-Table name, status, elapsed_ms, counts
$run.stages.failures
```

### Restart after a failure

หากขั้นตอนใดล้มเหลว ระบบจะข้ามขั้นตอนถัดไป ให้ดูสาเหตุใน `failures`
แก้ปัญหาแล้วรันคำสั่งเดิมอีกครั้ง ระบบจะใช้ไฟล์เดิมที่ผ่านการตรวจสอบและแยกบันทึกแต่ละรอบ

The command finishes independent city-days in the failing stage, skips later
stages and exits with code 1. Invalid options exit with code 2. Fix the cause
and repeat the same command with the same `--data-dir`. A retry validates
existing data, fetches only missing Bronze partitions, and rebuilds missing
or invalid Silver partitions. A damaged Bronze input requires inspection.

Run the [offline recovery demo](examples/restart_pipeline.py) in a temporary
directory with the following command.

```shell
python -m examples.restart_pipeline
```

The example deliberately blocks Chiang Mai's Silver file. The first attempt
reports one failure and skips audit and publication. The retry reuses three
Bronze responses and two Silver files, writes one Silver file, verifies all
72 hours and publishes successfully. The example cleans up its own files.

### Run individual stages

To step through the offline sample manually, use

```shell
python -m thai_weather ingest --sample
python -m thai_weather silver --date 2025-09-01
python -m thai_weather audit --date 2025-09-01
python -m thai_weather gold --date 2025-09-01
python -m thai_weather refresh
```

For a live download, omit `--city` to load all cities.

```shell
python -m thai_weather ingest --date 2025-09-02 --city bangkok
python -m thai_weather silver --date 2025-09-02 --city bangkok
python -m thai_weather ingest --date 2025-09-02
python -m thai_weather silver --date 2025-09-02
```

Use `--data-dir other-data` to isolate a run. A sample and a live request
for the same city and day share a key within one data directory.

## Backfill a date range

คำสั่ง `backfill` ใช้โหลดข้อมูลย้อนหลังหลายวัน รวมวันแรกและวันสุดท้าย
ลอง `--dry-run` เพื่อดูว่าขาดข้อมูลเมืองไหนและวันไหน โดยไม่เรียก API หรือเขียนไฟล์
หากโหลดไม่ครบ ให้รันคำสั่งเดิมอีกครั้ง ระบบจะดาวน์โหลดเฉพาะข้อมูลที่ขาด

Start with an offline preview after loading the sample. Use the same Python
environment as above. In PowerShell you can replace `python` with
`.\.venv\Scripts\python.exe`.

```shell
python -m thai_weather backfill --start 2025-09-01 --end 2025-09-02 --dry-run
```

If only the sample is present, all three cities are cached for 1 September.
The second day needs three downloads. The preview checks the existing Bronze
files without contacting Open-Meteo, writing files or running DuckDB.

```text
dry-run: 3 to fetch (at most 9 HTTP attempts), 3 cached, 0 failed, 6 city-days
```

Remove `--dry-run` to load the missing days and build hourly Parquet.
Use `--city bangkok` to select one city. Both dates follow Asia/Bangkok time.

```shell
python -m thai_weather backfill --start 2025-09-01 --end 2025-09-02
```

- **Request limit.** One run covers up to 31 calendar days. With all three
  cities that means at most 93 downloads, processed sequentially. Each
  download has at most three attempts including retries. Split longer
  ranges into consecutive batches.
- **Recovery.** A failure reports the city, date and stage. The remaining
  city-days still run. Retry the same command to reuse validated Bronze
  files. Silver is rebuilt from every valid input, including cached inputs,
  so a failed Parquet write can recover without a new download.
- **Exit status.** Zero means success, 1 means at least one city-day failed,
  and 2 indicates invalid arguments or missing dependencies. A corrupt
  Bronze partition fails validation and stays in place for inspection.

### Reproduce a partial failure offline

```shell
python -m unittest -v tests.test_backfill.BackfillTests.test_resume_downloads_only_failed_middle_day
```

This [test](tests/test_backfill.py) simulates a timeout on 1 September
between two successful Bangkok downloads. The retry fetches only 1 September.
A third run makes no requests. The three Parquet files still contain exactly
72 distinct hourly timestamps.

## Audit coverage and quality

ใช้ `audit` ตรวจข้อมูลดิบและไฟล์ Parquet โดยไม่เรียก API หรือแก้ไขไฟล์
ระบบจะแจ้งเมือง วันที่ และสาเหตุเมื่อข้อมูลขาดหาย มีชั่วโมงซ้ำ หน่วยผิด
หรือข้อมูลใน Silver ไม่ตรงกับต้นฉบับใน Bronze

Run the [audit](thai_weather/audit.py) after building the sample.
It checks every expected city and date, including dates with no files in either layer.

```shell
python -m thai_weather audit --date 2025-09-01
```

```text
2025-09-01  bangkok       PASS  24 hours
2025-09-01  chiang-mai    PASS  24 hours
2025-09-01  phuket        PASS  24 hours
audit: 3 passed, 0 failed, 3 city-days checked
```

To check a backfill, supply both dates and optionally a city. The dates are
inclusive in Asia/Bangkok. Use the same `--data-dir` as the load.

```shell
python -m thai_weather audit --start 2025-09-01 --end 2025-09-02 --city bangkok
```

With only the sample loaded, 2 September fails because both layers are
missing. The command reports each issue on standard error and continues
through the range. The summary counts each failed city-day once.
Exit codes are `0` for a clean audit, `1` for failed checks and `2` for
invalid arguments or a missing dependency.

| Check | What to do if it fails |
| --- | --- |
| Bronze response, manifest, checksum, units and 24 ordered local hours | Inspect the raw files. Preserve any damaged partition separately before reloading the affected city and date. |
| Silver columns, types, city, local hours, UTC conversion and unique city/UTC keys | Verify the Bronze input, then rebuild the affected Parquet file with `silver`. |
| Silver source URL, SHA-256 and measurements for each hour | Compare the raw response with the intended source. Once Bronze is correct, rebuild Silver and rerun the audit. |

The [offline tests](tests/test_audit.py) include a file with 24 rows but
two midnight readings and no 01:00 reading. The audit reports both the
duplicate key and the missing hour.

## Query daily weather in DuckDB

คำสั่ง `gold` สร้างมุมมอง `daily_weather` ใน DuckDB โดยแต่ละแถวสรุปข้อมูลของหนึ่งเมือง
ในหนึ่งวันตามเวลาไทย หากยังขาดข้อมูลฝนตอนเที่ยงคืนของวันถัดไป ยอดฝนจะเป็น `NULL`
ส่วนค่า `0` หมายถึงข้อมูลครบและไม่มีฝนตก

Run `python -m thai_weather gold` after building and auditing Silver. It creates
three views in `data/gold/weather.duckdb`. The `silver_hourly` view reads the
Parquet files directly. The [daily SQL model](thai_weather/sql/daily_weather.sql)
groups them by city and local date. The `weekly_weather` view compares cities
over seven days. All views see new Silver files on the next query.
Rerun `gold` if you move the data directory, since the catalog
stores the absolute path to Silver.

| Daily metrics | Local readings used | Coverage fields |
| --- | --- | --- |
| Minimum, mean and maximum temperature (°C), mean relative humidity (%) | 00:00 through 23:00 on the selected date | `observation_hours`, `observations_complete` |
| Total precipitation (mm) | 01:00 through 23:00 plus 00:00 the next day for the same city | `precipitation_hours`, `precipitation_complete` |

Each precipitation reading belongs to the hour that just ended. For example,
the reading at 00:00 on 2 September covers the final hour of 1 September.
The offline sample has 24 temperature and humidity readings but only 23
precipitation intervals for 1 September. Each group of metrics requires
exactly 24 valid, distinct hourly readings. An incomplete group returns
`NULL` for its metrics. A day with no observations has no row.

For complete precipitation on 1 September, include 2 September in the live
backfill. The optional `--city` and `--date` filters apply to the preview only.
Use `--data-dir` on all commands if working outside the default directory.

```shell
python -m thai_weather backfill --start 2025-09-01 --end 2025-09-02
python -m thai_weather audit --start 2025-09-01 --end 2025-09-02
python -m thai_weather gold --date 2025-09-01 --city bangkok
```

Open `data/gold/weather.duckdb` in DuckDB to query unrounded values.

```sql
SELECT city, local_date, temperature_min_c, temperature_mean_c, temperature_max_c,
       humidity_mean_pct, precipitation_total_mm, precipitation_complete
FROM daily_weather
WHERE local_date = DATE '2025-09-01'
ORDER BY city;
```

## Compare cities over seven days

ใช้ `gold --weekly` เพื่อดูอุณหภูมิเฉลี่ย ความชื้นสัมพัทธ์เฉลี่ย และปริมาณฝนสะสม
ของวันสิ้นสุดที่เลือกกับ 6 วันก่อนหน้า ระบบจัดอันดับแต่ละตัวแปรแยกกันจากมากไปน้อย
ถ้าข้อมูลตัวแปรใดไม่ครบ 7 วัน ค่าและอันดับของตัวแปรนั้นจะแสดงเป็น `NULL`

Try the [offline example](examples/preview_weekly.py) from the repository root.
It uses synthetic daily readings in memory and leaves your lakehouse untouched.

```powershell
.\.venv\Scripts\python.exe -m examples.preview_weekly
```

Phuket has no reading for 2 September. On 8 September, only six dates fall
inside its window. On 9 September, the window covers 3–9 September and Phuket
ties Bangkok at 31.00 °C. Chiang Mai takes second place.

To compare ERA5 data for 1–7 September, include 8 September for the final
midnight precipitation reading. These commands use a separate data directory.

```shell
python -m thai_weather backfill --start 2025-09-01 --end 2025-09-08 --data-dir data/weekly-demo
python -m thai_weather audit --start 2025-09-01 --end 2025-09-08 --data-dir data/weekly-demo
python -m thai_weather gold --weekly --date 2025-09-07 --data-dir data/weekly-demo
```

The [weekly SQL model](thai_weather/sql/weekly_weather.sql) keeps one row per
observed city and local date. A calendar `RANGE` prevents an older reading
from filling a gap. The single-day offline sample alone yields no full windows.

| Preview columns | Meaning |
| --- | --- |
| `obs_days`, `precip_days` | Days with complete observations and days with complete precipitation data. Dry days count toward precipitation coverage. |
| `mean_c`, `rh_pct`, `rain_mm` | Seven-day mean temperature (°C), mean relative humidity (%) and total precipitation (mm). Each requires seven complete days for its group. |
| `temp_rank`, `rh_rank`, `rain_rank` | Highest value ranks first among cities with complete data for that metric on that date. Values rounded to two decimals share a rank when equal. `DENSE_RANK` gives 1, 1, 2 for a tie at the top. |

Adding `--city phuket` filters the preview after ranking all eligible cities.
To see the same comparison in `data/weekly-demo/gold/weather.duckdb`, run

```sql
SELECT city, temperature_mean_c, temperature_rank,
       humidity_mean_pct, humidity_rank, precipitation_total_mm, precipitation_rank
FROM weekly_weather
WHERE local_date = DATE '2025-09-07'
ORDER BY temperature_rank, city;
```

## Refresh only affected dates

คำสั่ง `refresh` บันทึกผลรายวันและผลย้อนหลัง 7 วันลงใน DuckDB
เมื่อมีข้อมูลใหม่หรือแก้ข้อมูลเก่า ระบบจะคำนวณเฉพาะช่วงที่ได้รับผลกระทบ
ลองรันสองครั้งหลังสร้างและตรวจสอบข้อมูลตัวอย่าง ครั้งที่สองจะเห็นเลขศูนย์ทั้งสามช่อง

After the offline quick start, run the [refresh command](thai_weather/refresh.py)
twice from the repository root. It works without network access.

```powershell
.\.venv\Scripts\python.exe -m thai_weather refresh
.\.venv\Scripts\python.exe -m thai_weather refresh
```

The quick start already published a snapshot, so both calls should report
zero changes. If you built only Bronze and Silver from the sample, the first
call creates the snapshot and the second reuses it.

```text
refresh: 3 changed sources, 3 changed daily rows, 3 weekly rows written
refresh: 0 changed sources, 0 changed daily rows, 0 weekly rows written
```

In `data/gold/weather.duckdb`, the live views created by `gold` read current
Silver files. The tables under `snapshot` show the last successful refresh.
They remain queryable while new data is being prepared. Weekly rows include
coverage counts even before seven days are available.

```sql
SELECT city, local_date, temperature_mean_c, precipitation_total_mm
FROM snapshot.daily_weather ORDER BY local_date, city;

SELECT city, local_date, observation_days, precipitation_days, temperature_rank
FROM snapshot.weekly_weather ORDER BY local_date, city;
```

### How the refresh works

1. Each run inventories the whole data directory, verifies Bronze responses
   and compares the SHA-256 hashes of the original JSON and Parquet files
   with `snapshot.processed_sources`. Changed files must pass the Silver
   checks against Bronze. Unchanged files still incur the cost of hashing.
2. For a changed city and day, the daily model checks that day and the day
   before it. A corrected midnight reading can change the previous day's rain.
   Only daily rows that differ are inserted, updated or removed.
3. Each changed daily row affects seven possible window end dates, starting
   on that date. The weekly model reads six days of prior history and
   recalculates all cities on those end dates because rankings are shared.
   Overlapping windows are written once.
4. DuckDB commits both tables and their hashes in one transaction. A failure
   leaves the last successful snapshot in place. Fix the input and retry.

Finish loading files before running `refresh`. Use the same `--data-dir`
for all commands. A missing layer, invalid manifest or stale Silver file
stops publication. For a verified Bronze correction, rebuild the corresponding
Silver file and rerun `audit` and `refresh`. Removing both partition folders
retracts that city-day. An entirely empty input directory is rejected.
Use `python -m thai_weather refresh --full` after changing the SQL models
to rebuild the three snapshot tables from scratch.

### Reproduce a late arrival offline

```shell
python -m unittest -v tests.test_refresh.RefreshTests.test_late_partition_and_correction_match_full_rebuild_and_rerank_peers
```

This [test](tests/test_refresh.py) loads 16 days for two cities with Bangkok
missing on 8 September. Adding that date completes the 7 September rain total
and updates 16 weekly rows across both cities for 7–14 September. A later
temperature-only correction updates one daily row and 14 weekly rows.
Each result is checked against the live views and a full rebuild.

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
flowchart TD
    A["Open-Meteo · ERA5"] --> C["Validate units, location and local hours"]
    B["Offline samples"] --> C
    C --> D["Bronze · raw JSON + checksum manifest"]
    D -->|DuckDB| F["Silver · hourly Parquet"]
    D --> H{"Audit each city and day"}
    F --> H
    H -->|Fail| E["Log failures and stop before publication"]
    H -->|Pass| J["Refresh changed dates and dependent windows"]
    J --> K["Gold · daily and weekly snapshots in DuckDB"]
    K --> L["Offline HTML report"]
    F --> G["Live views · hourly, daily and weekly SQL"]
```

The [runner](thai_weather/pipeline.py) records each stage in a JSON log.
The [refresh](thai_weather/refresh.py) updates the source inventory and both
snapshot tables in one transaction. The [report](thai_weather/report.py) reads
those tables in a single read-only transaction. For exploration, live views
query the current Parquet files and can include changes awaiting publication.

### Operating limits

- Use one writer per local data directory. Finish a load before refreshing.
  Each refresh hashes the full inventory even when it rewrites only a few rows.
- The [three locations](thai_weather/source.py) use Asia/Bangkok local dates.
  ERA5 values estimate conditions in a grid cell. Nearby stations can differ.
- The offline sample supports one daily temperature and humidity comparison.
  A complete seven-day rainfall total needs the following midnight as well.
  See the [weekly example](#compare-cities-over-seven-days) for full coverage.
- Live runs fetch up to 31 days per batch and depend on archive availability.
  The [offline demo](docs/demo.md) measures local processing only.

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
