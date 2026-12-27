-- One row per city and local observation date, independent of the session time zone.
WITH readings AS (
    SELECT
        city,
        observed_at_local,
        temperature_2m_c,
        relative_humidity_2m_pct,
        precipitation_1h_mm,
        observed_at_local = date_trunc('hour', observed_at_local) AS on_hour
    FROM silver_hourly
),
conditions AS (
    SELECT
        city,
        observed_at_local::DATE AS local_date,
        count(DISTINCT observed_at_local) FILTER (
            WHERE on_hour AND isfinite(temperature_2m_c)
              AND relative_humidity_2m_pct BETWEEN 0 AND 100
        ) AS observation_hours,
        count(*) = 24 AND observation_hours = 24 AS observations_complete,
        min(temperature_2m_c) AS low_c,
        avg(temperature_2m_c ORDER BY observed_at_local) AS mean_c,
        max(temperature_2m_c) AS high_c,
        avg(relative_humidity_2m_pct ORDER BY observed_at_local) AS mean_humidity_pct
    FROM readings
    GROUP BY city, local_date
),
precipitation AS (
    -- A reading at 00:00 covers 23:00-00:00 on the previous local day.
    SELECT
        city,
        (observed_at_local - INTERVAL '1 hour')::DATE AS local_date,
        count(DISTINCT observed_at_local) FILTER (
            WHERE on_hour AND isfinite(precipitation_1h_mm) AND precipitation_1h_mm >= 0
        ) AS precipitation_hours,
        count(*) = 24 AND precipitation_hours = 24 AS precipitation_complete,
        sum(precipitation_1h_mm ORDER BY observed_at_local) AS total_mm
    FROM readings
    GROUP BY city, local_date
)
SELECT
    city,
    local_date,
    observation_hours,
    observations_complete,
    CASE WHEN observations_complete THEN low_c END AS temperature_min_c,
    CASE WHEN observations_complete THEN mean_c END AS temperature_mean_c,
    CASE WHEN observations_complete THEN high_c END AS temperature_max_c,
    CASE WHEN observations_complete THEN mean_humidity_pct END AS humidity_mean_pct,
    coalesce(precipitation_hours, 0) AS precipitation_hours,
    coalesce(precipitation_complete, false) AS precipitation_complete,
    CASE WHEN precipitation_complete THEN total_mm END AS precipitation_total_mm
FROM conditions
LEFT JOIN precipitation USING (city, local_date);
