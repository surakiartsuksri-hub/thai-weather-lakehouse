"""Run python -m examples.preview_weekly for a synthetic, in-memory comparison."""

import duckdb

from thai_weather.gold import WEEKLY_PREVIEW, WEEKLY_SQL


def load_example(db: duckdb.DuckDBPyConnection) -> None:
    """Give each city nine local dates, with 2 September missing in Phuket."""
    db.execute("""
        CREATE TABLE daily_weather AS
        SELECT city, make_date(2025, 9, d) AS local_date,
               true AS observations_complete, true AS precipitation_complete,
               (base_c + d)::DOUBLE AS temperature_mean_c,
               (base_pct + d)::DOUBLE AS humidity_mean_pct,
               (rain_factor * d)::DOUBLE AS precipitation_total_mm
        FROM (VALUES
            ('bangkok',    25.0, 70.0, 1.0),
            ('chiang-mai', 22.0, 75.0, 0.0),
            ('phuket',     25.0, 80.0, 2.0)
        ) AS cities(city, base_c, base_pct, rain_factor)
        CROSS JOIN range(1, 10) AS dates(d)
        WHERE city <> 'phuket' OR d <> 2
    """)


def main() -> None:
    with duckdb.connect() as db:
        load_example(db)
        db.execute(WEEKLY_SQL.read_text(encoding="utf-8"))
        print("Synthetic example. Phuket lacks 2 September and ties Bangkok for heat on 9 September.")
        db.sql(WEEKLY_PREVIEW + """
            WHERE local_date >= DATE '2025-09-08'
            ORDER BY local_date, temp_rank, city
        """).show(max_width=140)


if __name__ == "__main__":
    main()
