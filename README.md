# Weather ETL Pipeline — Airflow + dbt + Snowflake

A production-grade hourly ETL pipeline that ingests real-time weather data for 20 global cities, validates and transforms it through a three-layer Snowflake architecture (RAW → STAGING → MARTS), and orchestrates the entire workflow with Apache Airflow.

## Architecture

```
OpenWeatherMap API
       │
       ▼
 Python Ingestion
 (Pydantic validation
  + retry logic)
       │
       ▼
 Snowflake RAW layer
 (idempotent MERGE)
       │
       ▼
 dbt STAGING layer
 (cleaning, casting,
  quality filters)
       │
       ▼
 dbt MARTS layer
 (hourly + daily
  aggregates, window fns)
       │
       ▼
 BI / Downstream ML
```

Orchestrated end-to-end by **Apache Airflow** on an hourly schedule.

## Key features

- **Idempotent loads** — MERGE on `(city, recorded_at)` prevents duplicate rows on reruns
- **Pydantic schema validation** — rejects malformed API responses before they hit the warehouse
- **Exponential backoff** — 3-retry policy on all API calls
- **Incremental dbt models** — only processes new hours; full refresh available as needed
- **dbt tests** — not_null, accepted_range, and custom SQL assertions on every model
- **CI via GitHub Actions** — pytest + ruff lint on every push

## Tech stack

| Layer | Technology |
|---|---|
| Orchestration | Apache Airflow 2.8 |
| Ingestion | Python 3.11, Pydantic, Requests |
| Warehouse | Snowflake |
| Transformation | dbt-snowflake 1.7 |
| Containerization | Docker Compose |
| CI/CD | GitHub Actions |

## Quick start

```bash
# 1. Clone and configure
git clone https://github.com/Ayushprabhakar31/weather-etl-pipeline
cp .env.example .env
# Edit .env with your Snowflake credentials and OpenWeatherMap API key

# 2. Start Airflow
docker-compose up -d

# 3. Open Airflow UI
open http://localhost:8080   # admin / admin

# 4. Enable the weather_etl_pipeline DAG
```

## Project structure

```
├── dags/
│   └── weather_etl_dag.py       # Airflow DAG definition
├── ingestion/
│   ├── weather_client.py        # API client with retry + Pydantic
│   └── snowflake_loader.py      # Bulk loader with MERGE upserts
├── dbt/
│   ├── models/
│   │   ├── staging/             # stg_weather_readings (view)
│   │   └── marts/               # mart_weather_hourly, mart_city_daily_summary
│   └── tests/                   # Custom SQL data quality tests
├── tests/                       # pytest unit tests
├── docker-compose.yml
└── .github/workflows/ci.yml
```

## Data model

**RAW.WEATHER_READINGS** → raw API payload, append-only with MERGE dedup  
**STAGING.STG_WEATHER_READINGS** → cleaned, filtered, cast  
**MARTS.MART_WEATHER_HOURLY** → hourly agg per city with rolling 24h avg  
**MARTS.MART_CITY_DAILY_SUMMARY** → daily summary for BI dashboards

## Performance

- End-to-end latency: ~4 minutes per hourly run
- Ingestion lag (API → Snowflake): < 60 seconds
- dbt incremental run: ~90 seconds for 20 cities × 24 hours

## License

MIT
