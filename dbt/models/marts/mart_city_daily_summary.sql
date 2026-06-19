-- mart_city_daily_summary.sql
-- Daily weather summary per city for reporting and trend analysis.
{{ config(
    materialized='incremental',
    unique_key=['city', 'recorded_date'],
    on_schema_change='append_new_columns'
) }}

SELECT
    city,
    country,
    recorded_date,
    ROUND(AVG(avg_temp_c), 2)           AS daily_avg_temp_c,
    ROUND(MIN(min_temp_c), 2)           AS daily_min_temp_c,
    ROUND(MAX(max_temp_c), 2)           AS daily_max_temp_c,
    ROUND(AVG(avg_humidity_pct), 1)     AS daily_avg_humidity_pct,
    ROUND(AVG(avg_wind_speed_ms), 2)    AS daily_avg_wind_ms,
    ROUND(AVG(avg_cloud_pct), 1)        AS daily_avg_cloud_pct,
    MODE(dominant_condition)            AS dominant_condition,
    SUM(reading_count)                  AS total_readings,
    CURRENT_TIMESTAMP()                 AS updated_at
FROM {{ ref('mart_weather_hourly') }}
{% if is_incremental() %}
WHERE recorded_date > (SELECT MAX(recorded_date) FROM {{ this }})
{% endif %}
GROUP BY city, country, recorded_date
