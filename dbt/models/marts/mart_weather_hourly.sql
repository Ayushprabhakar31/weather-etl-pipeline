-- mart_weather_hourly.sql
-- Hourly aggregates per city — used by BI dashboards and downstream ML.
{{ config(
    materialized='incremental',
    unique_key=['city', 'recorded_hour'],
    on_schema_change='append_new_columns'
) }}

WITH hourly AS (
    SELECT
        city,
        country,
        recorded_hour,
        AVG(temperature_c)          AS avg_temp_c,
        MIN(temperature_c)          AS min_temp_c,
        MAX(temperature_c)          AS max_temp_c,
        AVG(feels_like_c)           AS avg_feels_like_c,
        AVG(humidity_pct)           AS avg_humidity_pct,
        AVG(pressure_hpa)           AS avg_pressure_hpa,
        AVG(wind_speed_ms)          AS avg_wind_speed_ms,
        AVG(cloud_coverage_pct)     AS avg_cloud_pct,
        AVG(visibility_m)           AS avg_visibility_m,
        MODE(weather_condition)     AS dominant_condition,
        COUNT(*)                    AS reading_count,
        MAX(ingested_at)            AS last_ingested_at
    FROM {{ ref('stg_weather_readings') }}
    {% if is_incremental() %}
    WHERE recorded_hour > (SELECT MAX(recorded_hour) FROM {{ this }})
    {% endif %}
    GROUP BY city, country, recorded_hour
)
SELECT
    *,
    avg_temp_c - LAG(avg_temp_c) OVER (PARTITION BY city ORDER BY recorded_hour)
                                        AS temp_change_from_prev_hour,
    AVG(avg_temp_c) OVER (
        PARTITION BY city
        ORDER BY recorded_hour
        ROWS BETWEEN 23 PRECEDING AND CURRENT ROW
    )                                   AS rolling_24h_avg_temp
FROM hourly
