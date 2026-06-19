-- Fails if any row has temperature outside physically plausible range.
SELECT city, recorded_at, temperature_c
FROM {{ ref('stg_weather_readings') }}
WHERE temperature_c NOT BETWEEN -90 AND 60
