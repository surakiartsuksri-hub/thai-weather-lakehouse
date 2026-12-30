# Delivery roadmap

The goal is a reproducible comparison of heat, humidity and rainfall across
three Thai cities. Each stage includes tests, a runnable example and updated
documentation. Completion dates use Asia/Bangkok time.

- [x] **01 · Ingest hourly weather** (2026-12-12)<br>
  Validate three city-day responses, preserve the raw bytes with checksums,
  demonstrate replay and recovery, and run the offline suite in CI.
- [x] **02 · Build the hourly Parquet dataset** (2026-12-13)<br>
  Convert validated bronze partitions to typed Silver Parquet with DuckDB.
  Include local and UTC timestamps, explicit measurement units and source
  lineage. Verify 72 unique city-hours after two sample runs.
- [x] **03 · Backfill a date range** (2026-12-14)<br>
  Support inclusive start and end dates, bounded requests and a dry run.
  Demonstrate that resuming a failed range only fetches missing partitions.
- [x] **04 · Audit coverage and quality** (2026-12-18)<br>
  Compare expected city-days against Bronze and Silver. Report missing
  partitions, duplicate keys, bad units and stale source checksums. Give
  failing checks a nonzero exit status.
- [x] **05 · Model daily city metrics in SQL** (2026-12-19)<br>
  Build a DuckDB daily view for temperature, humidity and precipitation.
  Test the preceding-hour convention across midnight. Mark rain totals
  incomplete when the next midnight is unavailable.
- [x] **06 · Compare cities over time** (2026-12-21)<br>
  Add seven-day rolling metrics and city rankings. Prove that missing
  dates and tied ranks behave correctly on a small deterministic dataset.
- [x] **07 · Refresh only affected dates** (2026-12-27)<br>
  Track processed source hashes and rebuild affected dates plus dependent
  windows. Compare incremental results with a clean rebuild after a late
  arrival or a corrected input.
- [x] **08 · Run and observe the pipeline** (2026-12-28)<br>
  Provide one command for ingest, transform, audit and publish. Record
  per-stage counts, timings and failures. Demonstrate restart after failure.
- [x] **09 · Publish a local weather report** (2026-12-29)<br>
  Export a self-contained HTML report with city comparisons, units, source
  attribution, coverage indicators and a table that also works offline.
- [x] **10 · Verify the complete project** (2026-12-30)<br>
  Reproduce the offline pipeline in a clean checkout and in CI. Document
  the final architecture, a sample analytical finding, recovery procedures,
  limitations and measured run time. Link the finished demo from the README.
  See the [verified demo](docs/demo.md) and [replay checks](examples/verify_demo.py).
