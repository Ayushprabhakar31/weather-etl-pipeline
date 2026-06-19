"""
Weather ETL DAG — runs hourly, fetches 20 global cities, loads to Snowflake RAW,
then triggers dbt to build STAGING and MARTS layers.
"""
import uuid
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from loguru import logger

CITIES = [
    "Los Angeles", "New York", "Chicago", "Houston", "Phoenix",
    "London", "Paris", "Berlin", "Tokyo", "Sydney",
    "Mumbai", "Singapore", "Dubai", "Toronto", "São Paulo",
    "Mexico City", "Seoul", "Shanghai", "Lagos", "Cairo"
]

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def extract_weather(**context):
    from ingestion.weather_client import WeatherAPIClient
    client = WeatherAPIClient()
    readings = client.fetch_batch(CITIES)
    batch_id = str(uuid.uuid4())
    serialized = [r.model_dump(mode="json") for r in readings]
    context["ti"].xcom_push(key="readings", value=serialized)
    context["ti"].xcom_push(key="batch_id", value=batch_id)
    logger.info(f"Extracted {len(readings)} readings, batch_id={batch_id}")
    return len(readings)


def load_to_snowflake(**context):
    from ingestion.snowflake_loader import SnowflakeLoader
    from ingestion.weather_client import WeatherReading
    from datetime import datetime, timezone
    ti = context["ti"]
    raw = ti.xcom_pull(key="readings", task_ids="extract_weather")
    batch_id = ti.xcom_pull(key="batch_id", task_ids="extract_weather")
    readings = [WeatherReading(**r) for r in raw]
    loader = SnowflakeLoader()
    try:
        inserted = loader.load_batch(readings, batch_id)
        logger.info(f"Loaded {inserted} rows, batch_id={batch_id}")
    finally:
        loader.close()
    return inserted


with DAG(
    dag_id="weather_etl_pipeline",
    description="Hourly weather ETL: OpenWeatherMap → Snowflake → dbt",
    default_args=DEFAULT_ARGS,
    schedule_interval="@hourly",
    start_date=days_ago(1),
    catchup=False,
    tags=["etl", "weather", "snowflake", "dbt"],
    doc_md="""
## Weather ETL Pipeline

Ingests real-time weather data for 20 global cities hourly.

### Architecture
`OpenWeatherMap API` → `Python (Pydantic validation)` → `Snowflake RAW` → `dbt STAGING` → `dbt MARTS`

### SLAs
- Extract: < 30s
- Load: < 60s
- dbt run: < 5 min
- End-to-end: < 10 min per hour
""",
) as dag:

    extract = PythonOperator(
        task_id="extract_weather",
        python_callable=extract_weather,
    )

    load = PythonOperator(
        task_id="load_to_snowflake",
        python_callable=load_to_snowflake,
    )

    dbt_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command="cd /opt/airflow/dbt && dbt run --select staging --profiles-dir .",
    )

    dbt_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command="cd /opt/airflow/dbt && dbt run --select marts --profiles-dir .",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/airflow/dbt && dbt test --profiles-dir .",
    )

    extract >> load >> dbt_staging >> dbt_marts >> dbt_test
