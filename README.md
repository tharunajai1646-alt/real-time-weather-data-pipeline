# Real-time weather data pipeline

This project samples current weather in Chennai once a day. Apache Airflow fetches observations from WeatherAPI, checks the measurements and writes them to PostgreSQL. A separate dbt run builds a daily report for Apache Superset.

~~~mermaid
flowchart LR
    A[WeatherAPI] --> B[Airflow fetch]
    B --> C[Validate measurements]
    C --> D[PostgreSQL upsert]
    E[Prepare schema] --> D
    D --> F[dbt staging view]
    F --> G[Daily report table]
    G --> H[Superset]
~~~

## What runs automatically

The [Airflow DAG](airflow/orchestrator.py) runs daily with catchup disabled, one active run and one retry after five minutes. It checks for missing fields, nonfinite values, invalid percentages and negative wind speeds. Repeating an observation updates its row using location, country and observation time.

The [staging view](dbt/models/staging.sql) standardizes units. The [weather report](dbt/models/weather_report.sql) groups observations by location and local date. Check observation_count before interpreting the minimum and maximum. With one observation they both equal the sampled temperature.

## Run locally with Docker Compose

Use a fresh clone and a new database. The schema task updates older records and removes duplicates. Back up any existing database before using it.

1. Copy **.env.example** to **.env**. Add a [WeatherAPI key](https://www.weatherapi.com/) and set the location. Generate different random hexadecimal strings for each password and the Superset secret key. Use at least 32 random bytes per value. For the Airflow Fernet key run the following locally and copy the result into .env.

~~~bash
python -c "import base64, secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())"
~~~

2. Validate the configuration and start the database and Airflow from the repository root.

~~~bash
docker compose config --quiet
docker compose up -d db airflow
docker compose logs airflow
~~~

3. Open [Airflow](http://localhost:8080) with the local standalone admin credentials. Enable **weather_data_dag**, trigger a run and wait for all four tasks to succeed. The database must contain the source table before dbt runs.

4. Refresh the report after ingestion. Repeat the dbt command for each refresh.

~~~bash
docker compose run --rm dbt run
docker compose exec db psql -U db_user -d db -c "SELECT * FROM dev.weather_report ORDER BY observed_on DESC LIMIT 10"
docker compose up -d superset
~~~

5. Open [Superset](http://localhost:8088) as admin using SUPERSET_ADMIN_PASSWORD. Add PostgreSQL with host **db**, port **5432**, database **db**, user **db_user** and WEATHER_DB_PASSWORD. Select **dev.weather_report**. Plot observed_on against average_temperature_c and filter by location_name. The repository includes the service configuration. Create charts locally.

## Checks and scope

Run **python test_weather.py** to exercise the DAG validation function offline. These tests do not require a live API or Airflow. Use **docker compose down** to stop the local stack.

The public version uses environment variables for credentials, binds published ports to localhost and runs the DAG processor through Airflow standalone. The original exploratory scripts, local database, logs and secrets are excluded. Keep .env private.
