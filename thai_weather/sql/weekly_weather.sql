-- Each daily_weather row represents one city and local date. Count complete
-- days inside a calendar window so an older reading cannot fill a date gap.
CREATE OR REPLACE VIEW weekly_weather AS
WITH rolling AS (
    SELECT
        city,
        local_date,
        count(*) FILTER (WHERE observations_complete) OVER seven_days AS observation_days,
        count(*) FILTER (WHERE precipitation_complete) OVER seven_days AS precipitation_days,
        avg(temperature_mean_c) OVER seven_days AS mean_c,
        avg(humidity_mean_pct) OVER seven_days AS mean_pct,
        sum(precipitation_total_mm) OVER seven_days AS total_mm
    FROM daily_weather
    WINDOW seven_days AS (
        PARTITION BY city ORDER BY local_date
        RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW
    )
),
metrics AS (
    -- Remove floating-point noise near rounding boundaries. Rank cities
    -- at the same precision readers see and leave incomplete metrics unranked.
    SELECT
        city,
        local_date,
        observation_days,
        precipitation_days,
        CASE WHEN observation_days = 7
            THEN round(mean_c::DECIMAL(18,9), 2) END AS temperature_mean_c,
        CASE WHEN observation_days = 7
            THEN round(mean_pct::DECIMAL(18,9), 2) END AS humidity_mean_pct,
        CASE WHEN precipitation_days = 7
            THEN round(total_mm::DECIMAL(18,9), 2) END AS precipitation_total_mm
    FROM rolling
)
SELECT
    *,
    CASE WHEN temperature_mean_c IS NOT NULL THEN
        dense_rank() OVER (PARTITION BY local_date ORDER BY temperature_mean_c DESC NULLS LAST)
    END AS temperature_rank,
    CASE WHEN humidity_mean_pct IS NOT NULL THEN
        dense_rank() OVER (PARTITION BY local_date ORDER BY humidity_mean_pct DESC NULLS LAST)
    END AS humidity_rank,
    CASE WHEN precipitation_total_mm IS NOT NULL THEN
        dense_rank() OVER (PARTITION BY local_date ORDER BY precipitation_total_mm DESC NULLS LAST)
    END AS precipitation_rank
FROM metrics;
