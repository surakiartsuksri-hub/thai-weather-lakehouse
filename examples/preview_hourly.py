"""Run from the repository root after building the Silver sample."""

import duckdb


def main() -> None:
    with duckdb.connect() as db:
        db.execute("SET TimeZone = 'UTC'")
        db.execute("""
            CREATE VIEW weather AS
            SELECT * FROM read_parquet('data/silver/city=*/date=2025-09-01/hourly.parquet')
        """)
        rows, unique_hours = db.execute("""
            SELECT count(*), count(DISTINCT (city, observed_at_utc))
            FROM weather
        """).fetchall()[0]
        print(f"{rows} rows, {unique_hours} unique city-hours")
        db.sql("""
            SELECT city, observed_at_local AS local_time, observed_at_utc AS utc_time,
                   temperature_2m_c AS temp_c, relative_humidity_2m_pct AS rh_pct,
                   precipitation_1h_mm AS precip_mm
            FROM weather
            WHERE hour(observed_at_local) = 14
            ORDER BY city
        """).show(max_width=140)


if __name__ == "__main__":
    main()
