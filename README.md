# 🌤️ Weather Data Pipeline

An end-to-end data engineering pipeline that collects hourly weather data from OpenWeather API, stores it in AWS S3, transforms it through a medallion architecture in Snowflake using dbt, and orchestrates everything with Apache Airflow.

---

## 📐 Architecture

```
OpenWeather API
      ↓
  AWS S3 (raw JSON)
      ↓
  Snowflake RAW        ← Airflow: weather_s3_to_snowflake
      ↓
  dbt Bronze           ← Airflow: weather_dbt_transform_bronze
      ↓
  dbt Silver           ← Airflow: weather_dbt_transform_silver
      ↓
  dbt Gold             ← Airflow: weather_dbt_transform_gold
    ├── DIM_LOCATION
    └── FACT_DAILY_WEATHER
```

---

## 🛠️ Tech Stack

| Layer | Technology |
|---|---|
| Data Source | OpenWeather API |
| Storage | AWS S3 |
| Data Warehouse | Snowflake |
| Transformation | dbt (dbt-core + dbt-snowflake) |
| Orchestration | Apache Airflow 3.x |
| Containerization | Docker / Docker Compose |
| Version Control | Git |

---

## 📁 Project Structure

```
Weather_DB/
├── dags/
│   ├── OpenWeather_to_AWS.py      # OpenWeather → S3
│   ├── AWS_to_Snowflake.py        # S3 → Snowflake ingestion
│   ├── Bronze_Model.py            # dbt bronze build + test
│   ├── Silver_Model.py            # dbt silver build + test
│   ├── Gold_Model.py              # dbt gold build + test
│   └── Raw_Freshness_Check.py     # dbt source freshness monitoring
├── weather_db_project/            # dbt project
│   ├── models/
│   │   ├── sources/               # raw JSON
│   │   ├── bronze/                # raw JSON flattening
│   │   ├── silver/                # cleaning, deduplication, enrichment
│   │   └── gold/                  # star schema (fact + dimension)
│   ├── macros/
│   ├── tests/
│   ├── packages.yml
│   └── dbt_project.yml
├── Dockerfile
├── docker-compose.yml
└── .env
```

---

## 🔄 Pipeline Design

### Ingestion (S3 → Snowflake)
- Pulls hourly weather data from OpenWeather API for multiple cities including London, New York, Los Angeles, Hong Kong, Tokyo, New Taipei City, Sydney, Singapore, Dubai, Berlin, and Toronto.
- Stores raw JSON files in S3 with partitioned path: `source/weather/date={YYYYMMDD}/city={city}/{HHMMSS}.json`
- Loads into Snowflake RAW layer using `COPY INTO` with `FORCE=FALSE` to prevent duplicates
- Uses Airflow `Asset` to trigger downstream DAGs only after successful load

### Bronze Layer
- Flattens raw JSON into typed columns
- Preserves all source fields
- Adds metadata columns (`LOADED_AT`, `TRANSFORMED_AT`)
- Materialized as **incremental** table

### Silver Layer
- Deduplicates observations within the same hour window using `QUALIFY ROW_NUMBER()`
- Adds derived columns: `TEMP_FAHRENHEIT`, `VISIBILITY_KM`, `DAY_OR_NIGHT`, `OBSERVATION_DATE`, `OBSERVATION_HOUR`
- Handles `COALESCE` for pressure fields
- Validates data with range checks on temperature and humidity
- Materialized as **incremental** table

### Gold Layer (Star Schema)
- `DIM_LOCATION` — city dimension with geographic attributes
- `FACT_DAILY_WEATHER` — daily aggregations per city (avg/min/max temp, total rain, etc.)
- Materialized as **table** for fast dashboard queries

---

## 🔗 Airflow DAG Dependencies

Uses Airflow 3.x **Asset-based triggering** for event-driven pipeline execution:

```
weather_s3_to_snowflake
    ↓ emits snowflake_raw_asset
    ├── weather_source_freshness_check   (monitoring)
    └── weather_dbt_transform_bronze
            ↓ emits bronze_asset
        weather_dbt_transform_silver
            ↓ emits silver_asset
        weather_dbt_transform_gold
```

Each DAG only triggers when the upstream asset is successfully updated — preventing transformations from running on stale or failed data.

---

## 🧪 Data Quality

dbt tests are applied at every layer:

| Layer | Tests |
|---|---|
| Bronze | `not_null`, `unique` on primary keys |
| Silver | `not_null`, `unique`, `accepted_range` for temperature/humidity |
| Gold | `not_null`, `unique`, `relationships` (FK to DIM_LOCATION), `accepted_range` |

Source freshness checks ensure RAW data is updated within expected intervals:
- **Warn** after 25 hours without new data
- **Error** after 49 hours without new data

---

## 🚀 Setup

### Prerequisites
- Docker Desktop
- Snowflake account
- AWS account with S3 bucket
- OpenWeather API key

### 1. Clone the repository
```bash
git clone https://github.com/BWMH/Weather-Data-Pipeline.git
cd Weather_DB
```

### 2. Configure environment variables
```bash
cp .env.example .env
# SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD
# AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY
# OPENWEATHER_API_KEY
```

### 3. Build and start Airflow
```bash
docker-compose build
docker-compose up -d
```

### 4. Access Airflow UI
```
http://localhost:8080
Username: airflow
Password: airflow
```

### 5. Configure Airflow connections
Go to **Admin → Connections** and add:
- `snowflake_conn` — Snowflake connection with your credentials

### 6. Install dbt packages
```bash
cd weather_db_project
dbt deps
```

---

## 🌿 Git Branch Strategy

| Branch | Purpose |
|---|---|
| `main` | Production-ready code |
| `api_to_aws` | OpenWeather API → S3 ingestion |
| `airflow_setup` | Airflow pipeline to upload to S3 |
| `s3_to_snowflake` | S3 → Snowflake ingestion DAG |
| `DBT` | dbt Bronze/Silver/Gold models |
| `DBT-Test` | dbt tests and source freshness |

---

## 📊 Data Model

### Silver Layer (hourly observations)
| Column | Type | Description |
|---|---|---|
| `OBSERVATION_ID` | VARCHAR | Unique observation hash |
| `CITY_ID` | NUMBER | City identifier |
| `OBSERVATION_TIMESTAMP` | TIMESTAMP | Original observation time |
| `OBSERVATION_DATE` | DATE | Derived date |
| `OBSERVATION_HOUR` | NUMBER | Hour of day (0-23) |
| `TEMP_CELSIUS` | FLOAT | Temperature in Celsius |
| `TEMP_FAHRENHEIT` | FLOAT | Temperature in Fahrenheit |
| `HUMIDITY` | FLOAT | Humidity percentage |
| `VISIBILITY_KM` | FLOAT | Visibility in kilometers |
| `DAY_OR_NIGHT` | VARCHAR | Derived from weather icon |
| `RAIN_1H` | FLOAT | Rainfall in last hour (mm) |
| `WIND_SPEED` | FLOAT | Wind speed (m/s) |

### Gold Layer
**`FACT_DAILY_WEATHER`** — daily aggregations per city  
**`DIM_LOCATION`** — city dimension with geographic attributes