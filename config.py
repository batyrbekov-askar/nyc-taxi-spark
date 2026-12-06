"""
Единое место для всех настроек проекта.
"""

import os
from pathlib import Path

# Источник данных (NYC TLC)
BASE_URL = "https://d37ci6vzurychx.cloudfront.net"
TAXI_TYPE = "yellow"
TRIP_MONTHS = ["2024-01", "2024-02", "2024-03"]

# Наборы данных и слои
# относительные пути внутри папки data/
RAW_TRIPS = "raw/trips"
RAW_ZONES = "raw/zones"
SILVER_TRIPS = "silver/trips"
GOLD_DIR = "gold"

# Схемы входных данных
ZONES_SCHEMA = "location_id INT, borough STRING, zone STRING, service_zone STRING"

# Пути на компьютере (Windows) — для скачивания
PROJECT_ROOT = Path(__file__).resolve().parent
LOCAL_DATA_DIR = PROJECT_ROOT / "data"

# Пути внутри контейнеров — для Spark
SPARK_DATA_DIR = "/data"

# Подключение к Spark
SPARK_REMOTE = os.getenv("SPARK_REMOTE", "sc://localhost:15002")


ZONES_URL = f"{BASE_URL}/misc/taxi_zone_lookup.csv"

# Правила очистки (обоснование — в docs/data_profiling.md)
PERIOD_START = "2024-01-01"      # включительно
PERIOD_END = "2024-04-01"        # не включительно
MAX_DURATION_MIN = 6 * 60        # поездка не дольше 6 часов
MAX_FARE = 500                   # тариф не больше $500
MAX_DISTANCE = 100               # не больше 100 миль


# Gold-витрины
GOLD_DAILY = "gold/daily_summary"
GOLD_HOURLY = "gold/hourly_demand"
GOLD_ZONES = "gold/zone_stats"
GOLD_TIPS = "gold/tips_by_hour"

CARD_PAYMENT = 1   # payment_type: оплата картой (чаевые записываются только для карт)

def local_path(relative: str) -> Path:
    """
    Путь на Windows: для скриптов, которые работают без Spark.
    """
    return LOCAL_DATA_DIR / relative

def spark_path(relative: str) -> str:
    """
    Путь внутри контейнеров: для spark.read / df.write.
    """
    return f"{SPARK_DATA_DIR}/{relative}"

def trip_url(month: str) -> str:
    return f"{BASE_URL}/trip-data/{TAXI_TYPE}_tripdata_{month}.parquet"