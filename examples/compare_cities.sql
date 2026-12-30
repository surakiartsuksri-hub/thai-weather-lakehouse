-- Run against gold/weather.duckdb after publishing the offline sample.
SELECT
    city,
    count(*) AS hourly_rows,
    count(DISTINCT observed_at_utc) AS unique_hours,
    round(avg(temperature_2m_c), 2) AS mean_c,
    round(avg(relative_humidity_2m_pct), 2) AS mean_rh_pct
FROM silver_hourly
WHERE observed_at_local::DATE = DATE '2025-09-01'
GROUP BY city
ORDER BY mean_c DESC, city;
