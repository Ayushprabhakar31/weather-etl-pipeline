-- stg_weather_readings.sql
-- Cleans and casts raw weather data; applies basic quality filters.
{{ config(materialized='view') }}

SELECT
    CITY                                            AS city,
    COUNTRY                                         AS country,
    TEMPERATURE_C                                   AS temperature_c,
    FEELS_LIKE_C                                    AS feels_like_c,
    HUMIDITY_PCT                                    AS humidity_pct,
    PRESSURE_HPA                                    AS pressure_hpa,
    WIND_SPEED_MS                                   AS wind_speed_ms,
    WIND_DIR_DEG                                    AS wind_direction_deg,
    UPPER(WEATHER_MAIN)                             AS weather_condition,
    LOWER(WEATHER_DESC)                             AS weather_description,
    COALESCE(VISIBILITY_M, 10000)                   AS visibility_m,
    CLOUD_COVER_PCT                                 AS cloud_coverage_pct,
    RECORDED_AT                                     AS recorded_at,
    DATE_TRUNC('hour', RECORDED_AT)                 AS recorded_hour,
    DATE(RECORDED_AT)                               AS recorded_date,
    INGESTED_AT                                     AS ingested_at,
    BATCH_ID                                        AS batch_id,
    DATEDIFF('minute', RECORDED_AT, INGESTED_AT)    AS ingestion_lag_min
FROM {{ source('raw', 'weather_readings') }}
WHERE
    TEMPERATURE_C BETWEEN -90 AND 60   -- plausible temperature range
    AND HUMIDITY_PCT BETWEEN 0 AND 100
    AND PRESSURE_HPA BETWEEN 870 AND 1085
    AND RECORDED_AT >= DATEADD('day', -7, CURRENT_TIMESTAMP())
