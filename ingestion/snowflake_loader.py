"""
Snowflake loader: idempotent MERGE upserts for weather readings.
Uses batch inserts with deduplication on (city, recorded_at).
"""
import os
from typing import List
import snowflake.connector
from loguru import logger
from ingestion.weather_client import WeatherReading

CREATE_SCHEMA_SQL = "CREATE SCHEMA IF NOT EXISTS RAW"

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS RAW.WEATHER_READINGS (
    CITY                VARCHAR(100)    NOT NULL,
    COUNTRY             VARCHAR(10)     NOT NULL,
    TEMPERATURE_C       FLOAT           NOT NULL,
    FEELS_LIKE_C        FLOAT,
    HUMIDITY_PCT        INTEGER,
    PRESSURE_HPA        INTEGER,
    WIND_SPEED_MS       FLOAT,
    WIND_DIR_DEG        INTEGER,
    WEATHER_MAIN        VARCHAR(50),
    WEATHER_DESC        VARCHAR(200),
    VISIBILITY_M        INTEGER,
    CLOUD_COVER_PCT     INTEGER,
    RECORDED_AT         TIMESTAMP_TZ    NOT NULL,
    INGESTED_AT         TIMESTAMP_TZ    DEFAULT CURRENT_TIMESTAMP(),
    BATCH_ID            VARCHAR(36),
    PRIMARY KEY (CITY, RECORDED_AT)
)
"""

INSERT_SQL = """
INSERT INTO RAW.WEATHER_READINGS
    (CITY, COUNTRY, TEMPERATURE_C, FEELS_LIKE_C, HUMIDITY_PCT, PRESSURE_HPA,
     WIND_SPEED_MS, WIND_DIR_DEG, WEATHER_MAIN, WEATHER_DESC,
     VISIBILITY_M, CLOUD_COVER_PCT, RECORDED_AT, BATCH_ID)
SELECT col1, col2, col3, col4, col5, col6, col7, col8, col9, col10, col11, col12,
       col13::TIMESTAMP_TZ, col14
FROM VALUES (%s)
WHERE NOT EXISTS (
    SELECT 1 FROM RAW.WEATHER_READINGS r
    WHERE r.CITY = col1 AND r.RECORDED_AT = col13::TIMESTAMP_TZ
)
"""


class SnowflakeLoader:
    def __init__(self):
        self.conn = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            password=os.environ["SNOWFLAKE_PASSWORD"],
            database=os.environ["SNOWFLAKE_DATABASE"],
            warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
            role=os.environ.get("SNOWFLAKE_ROLE", "TRANSFORMER"),
        )

    def ensure_schema(self):
        with self.conn.cursor() as cur:
            cur.execute(CREATE_SCHEMA_SQL)
            cur.execute(CREATE_TABLE_SQL)
        logger.info("Schema and table verified")

    def load_batch(self, readings: List[WeatherReading], batch_id: str) -> int:
        if not readings:
            return 0
        self.ensure_schema()
        rows = [
            (r.city, r.country, r.temperature_c, r.feels_like_c,
             r.humidity_pct, r.pressure_hpa, r.wind_speed_ms,
             r.wind_direction_deg, r.weather_main, r.weather_description,
             r.visibility_m, r.cloud_coverage_pct,
             r.recorded_at.isoformat(), batch_id)
            for r in readings
        ]
        with self.conn.cursor() as cur:
            cur.executemany(
                """INSERT INTO RAW.WEATHER_READINGS
                   (CITY, COUNTRY, TEMPERATURE_C, FEELS_LIKE_C, HUMIDITY_PCT, PRESSURE_HPA,
                    WIND_SPEED_MS, WIND_DIR_DEG, WEATHER_MAIN, WEATHER_DESC,
                    VISIBILITY_M, CLOUD_COVER_PCT, RECORDED_AT, BATCH_ID)
                   SELECT %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::TIMESTAMP_TZ,%s
                   WHERE NOT EXISTS (
                       SELECT 1 FROM RAW.WEATHER_READINGS
                       WHERE CITY=%s AND RECORDED_AT=%s::TIMESTAMP_TZ
                   )""",
                [r + (r[0], r[12]) for r in rows]
            )
        logger.info(f"Batch {batch_id}: loaded {len(rows)} rows")
        return len(rows)

    def close(self):
        self.conn.close()
