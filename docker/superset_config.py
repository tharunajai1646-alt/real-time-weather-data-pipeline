import os
from urllib.parse import quote_plus

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
password = quote_plus(os.environ["DATABASE_PASSWORD"])
SQLALCHEMY_DATABASE_URI = f"postgresql+psycopg2://superset_user:{password}@superset-db:5432/superset_db"
CACHE_CONFIG = {
    "CACHE_TYPE": "RedisCache",
    "CACHE_REDIS_HOST": "redis",
    "CACHE_DEFAULT_TIMEOUT": 300,
    "CACHE_KEY_PREFIX": "weather_",
}
DATA_CACHE_CONFIG = CACHE_CONFIG
