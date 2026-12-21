from datetime import datetime, timedelta
import json
import math
import os
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

import psycopg2
from airflow.sdk import dag, task


def fetch_weather_data():
    api_key = os.getenv("WEATHER_API_KEY")
    if not api_key:
        raise RuntimeError("Set WEATHER_API_KEY in .env before running the weather task.")

    query = urlencode(
        {"key": api_key, "q": os.getenv("WEATHER_API_LOCATION", "Chennai")}
    )
    url = f"https://api.weatherapi.com/v1/current.json?{query}"

    try:
        with urlopen(url, timeout=30) as response:
            weather = json.load(response)
    except HTTPError as error:
        raise RuntimeError(
            f"WeatherAPI returned HTTP status {error.code}."
        ) from error
    except URLError as error:
        raise RuntimeError("Could not connect to WeatherAPI.") from error

    if "error" in weather:
        error_code = weather["error"].get("code", "unknown")
        raise RuntimeError(f"WeatherAPI returned error code {error_code}.")

    return weather


def connect_to_weather_database():
    return psycopg2.connect(
        host=os.getenv("WEATHER_DB_HOST", "db"),
        port=os.getenv("WEATHER_DB_PORT", "5432"),
        database=os.getenv("WEATHER_DB_NAME", "db"),
        user=os.getenv("WEATHER_DB_USER", "db_user"),
        password=os.environ["WEATHER_DB_PASSWORD"],
    )


@dag(
    dag_id="weather_data_dag",
    schedule="@daily",
    start_date=datetime(2023, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
)
def weather_data_dag():
    @task
    def fetch_weather_data_task():
        return fetch_weather_data()

    @task
    def validate_weather_data_task(weather):
        if not isinstance(weather, dict):
            raise ValueError("WeatherAPI returned a non-object response.")
        location = weather.get("location")
        current = weather.get("current")
        if not isinstance(location, dict) or not isinstance(current, dict):
            raise ValueError("WeatherAPI response is missing location or current data.")

        try:
            observed_at = datetime.fromisoformat(
                current.get("last_updated") or location["localtime"]
            )
            temperature = float(current["temp_c"])
            humidity = float(current["humidity"])
            wind_speed = float(current["wind_kph"])
            cloud = int(current.get("cloud", 0))
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError("WeatherAPI response contains invalid weather fields.") from error

        location_name = location.get("name")
        if not isinstance(location_name, str) or not location_name.strip():
            raise ValueError("WeatherAPI response is missing the location name.")
        if not all(math.isfinite(value) for value in (temperature, humidity, wind_speed)):
            raise ValueError("WeatherAPI returned a non-finite weather measurement.")
        if not 0 <= humidity <= 100 or not 0 <= cloud <= 100 or wind_speed < 0:
            raise ValueError("WeatherAPI returned humidity, cloud, or wind outside valid ranges.")

        condition = current.get("condition")
        condition_text = (
            condition.get("text", "Unknown")
            if isinstance(condition, dict)
            else "Unknown"
        )
        return {
            "date": observed_at.date().isoformat(),
            "observed_at": observed_at.isoformat(sep=" "),
            "location_name": location_name.strip(),
            "region": location.get("region") or "",
            "country": location.get("country") or "",
            "temperature": temperature,
            "humidity": humidity,
            "wind_speed": wind_speed,
            "condition_text": condition_text or "Unknown",
            "cloud": cloud,
        }

    @task
    def ensure_weather_database_task():
        with connect_to_weather_database() as conn:
            with conn.cursor() as cursor:
                cursor.execute("CREATE SCHEMA IF NOT EXISTS dev")
                cursor.execute(
                    """
                    CREATE TABLE IF NOT EXISTS dev.raw_weather_data (
                        id SERIAL PRIMARY KEY,
                        date DATE NOT NULL,
                        temperature FLOAT NOT NULL,
                        humidity FLOAT NOT NULL,
                        wind_speed FLOAT NOT NULL,
                        location_name TEXT,
                        region TEXT,
                        country TEXT,
                        observed_at TIMESTAMP,
                        condition_text TEXT,
                        cloud INTEGER
                    )
                    """
                )
                for statement in (
                    "ALTER TABLE dev.raw_weather_data ADD COLUMN IF NOT EXISTS location_name TEXT",
                    "ALTER TABLE dev.raw_weather_data ADD COLUMN IF NOT EXISTS region TEXT",
                    "ALTER TABLE dev.raw_weather_data ADD COLUMN IF NOT EXISTS country TEXT",
                    "ALTER TABLE dev.raw_weather_data ADD COLUMN IF NOT EXISTS observed_at TIMESTAMP",
                    "ALTER TABLE dev.raw_weather_data ADD COLUMN IF NOT EXISTS condition_text TEXT",
                    "ALTER TABLE dev.raw_weather_data ADD COLUMN IF NOT EXISTS cloud INTEGER",
                ):
                    cursor.execute(statement)
                cursor.execute(
                    """
                    UPDATE dev.raw_weather_data
                    SET location_name = COALESCE(location_name, %s),
                        region = COALESCE(region, ''),
                        country = COALESCE(country, ''),
                        condition_text = COALESCE(condition_text, 'Unknown'),
                        cloud = COALESCE(cloud, 0)
                    WHERE location_name IS NULL
                       OR region IS NULL
                       OR country IS NULL
                       OR condition_text IS NULL
                       OR cloud IS NULL
                    """,
                    (os.getenv("WEATHER_API_LOCATION", "Chennai"),),
                )
                cursor.execute(
                    """
                    ALTER TABLE dev.raw_weather_data
                        ALTER COLUMN location_name SET NOT NULL,
                        ALTER COLUMN region SET NOT NULL,
                        ALTER COLUMN country SET NOT NULL,
                        ALTER COLUMN condition_text SET NOT NULL,
                        ALTER COLUMN cloud SET NOT NULL
                    """
                )
                cursor.execute(
                    """
                    WITH duplicates AS (
                        SELECT id,
                               ROW_NUMBER() OVER (
                                   PARTITION BY date, location_name, country,
                                                temperature, humidity, wind_speed
                                   ORDER BY id DESC
                               ) AS row_number
                        FROM dev.raw_weather_data
                        WHERE observed_at IS NULL
                    )
                    DELETE FROM dev.raw_weather_data AS raw
                    USING duplicates
                    WHERE raw.id = duplicates.id
                      AND duplicates.row_number > 1
                    """
                )
                cursor.execute(
                    """
                    WITH duplicates AS (
                        SELECT id,
                               ROW_NUMBER() OVER (
                                   PARTITION BY location_name, country, observed_at
                                   ORDER BY id DESC
                               ) AS row_number
                        FROM dev.raw_weather_data
                        WHERE observed_at IS NOT NULL
                    )
                    DELETE FROM dev.raw_weather_data AS raw
                    USING duplicates
                    WHERE raw.id = duplicates.id
                      AND duplicates.row_number > 1
                    """
                )
                cursor.execute(
                    """
                    CREATE UNIQUE INDEX IF NOT EXISTS
                        uq_raw_weather_data_location_observed_at
                    ON dev.raw_weather_data (location_name, country, observed_at)
                    WHERE observed_at IS NOT NULL
                    """
                )
        return True

    @task
    def upsert_weather_data_task(weather, database_ready):
        if not database_ready:
            raise RuntimeError("Weather database setup did not complete.")

        with connect_to_weather_database() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO dev.raw_weather_data
                        (date, temperature, humidity, wind_speed,
                         location_name, region, country, observed_at,
                         condition_text, cloud)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (location_name, country, observed_at)
                    WHERE observed_at IS NOT NULL
                    DO UPDATE SET
                        date = EXCLUDED.date,
                        temperature = EXCLUDED.temperature,
                        humidity = EXCLUDED.humidity,
                        wind_speed = EXCLUDED.wind_speed,
                        region = EXCLUDED.region,
                        condition_text = EXCLUDED.condition_text,
                        cloud = EXCLUDED.cloud
                    """,
                    (
                        weather["date"],
                        weather["temperature"],
                        weather["humidity"],
                        weather["wind_speed"],
                        weather["location_name"],
                        weather["region"],
                        weather["country"],
                        weather["observed_at"],
                        weather["condition_text"],
                        weather["cloud"],
                    ),
                )

    fetched_weather = fetch_weather_data_task()
    validated_weather = validate_weather_data_task(fetched_weather)
    database_ready = ensure_weather_database_task()
    upsert_weather_data_task(validated_weather, database_ready)

weather_data_dag()

