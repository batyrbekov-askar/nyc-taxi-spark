import time

import pyspark.sql.functions as F

from common.readers import read_silver_trips, read_zones
from common.spark_session import get_spark

spark = get_spark(progress=False)

trips = read_silver_trips(spark)
zones = read_zones(spark).withColumnRenamed("location_id", "pickup_location_id")


def measure(name: str, df, runs: int = 3) -> None:
    """Выполняет запрос несколько раз и печатает лучшее время."""
    times = []
    for _ in range(runs):
        start = time.perf_counter()
        df.write.format("noop").mode("overwrite").save()
        times.append(time.perf_counter() - start)
    print(f"{name:<25} лучшее: {min(times):.2f} c   все: {[round(t, 2) for t in times]}")


def join_query():
    """Join поездок со справочником без явной подсказки broadcast."""
    return (trips
            .join(zones, on="pickup_location_id", how="left")
            .groupBy("borough")
            .agg(F.count("*").alias("trips"),
                 F.sum("total_amount").alias("revenue")))


# Эксперимент 1: broadcast join vs sort-merge join
# на своих данных измерить, как работают оптимизации
print("\n=== Эксперимент 1: JOIN ===")

# A. По умолчанию: Spark сам выберет broadcast (справочник < 10 МБ)
measure("A. broadcast join", join_query())

# B. Запрещаем broadcast: Spark вынужден делать sort-merge join
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
measure("B. sort-merge join", join_query())

# Возвращаем настройку по умолчанию (10 МБ)
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")

# Эксперимент 2: cache
# Вопрос: если из одних данных строить несколько витрин, поможет ли cache()?
print("\n=== Эксперимент 2: CACHE ===")

COLUMNS = ["pickup_date", "pickup_hour", "pickup_location_id",
           "payment_type", "fare_amount", "tip_amount", "total_amount"]

def several_marts(df):
    """Четыре разных агрегации по одним и тем же данным."""
    return [
        df.groupBy("pickup_date").agg(F.count("*"), F.sum("total_amount")),
        df.groupBy("pickup_hour").agg(F.count("*"), F.avg("total_amount")),
        df.groupBy("pickup_location_id").agg(F.count("*"), F.sum("total_amount")),
        df.groupBy("payment_type").agg(F.sum("tip_amount"), F.sum("fare_amount")),
    ]


def measure_many(name: str, dfs, runs: int = 3) -> None:
    """Выполняет набор запросов несколько раз и печатает лучшее суммарное время."""
    times = []
    for _ in range(runs):
        start = time.perf_counter()
        for df in dfs:
            df.write.format("noop").mode("overwrite").save()
        times.append(time.perf_counter() - start)
    print(f"{name:<25} лучшее: {min(times):.2f} c   все: {[round(t, 2) for t in times]}")


base = trips.select(COLUMNS)

# A. Без кэша: каждая агрегация заново читает parquet с диска
measure_many("A. без cache", several_marts(base))

# B. С кэшем: данные один раз загружаются в память executor'ов
cached = base.cache()
cached.count()                     # действие, которое реально заполняет кэш
measure_many("B. с cache", several_marts(cached))

input("\nПосмотри вкладку Storage в Spark UI и нажми Enter...")
cached.unpersist()                 # освобождаем память

# Эксперимент 3: AQE
# Вопрос: что даёт AQE на обычном groupBy?
print("\n=== Эксперимент 3: AQE ===")

def group_query():
    return trips.groupBy("pickup_location_id").agg(F.count("*"), F.sum("total_amount"))

# A. AQE включён (по умолчанию в Spark 4)
measure("A. AQE on", group_query())

# B. AQE выключен: после shuffle всегда 200 задач
spark.conf.set("spark.sql.adaptive.enabled", "false")
measure("B. AQE off", group_query())

spark.conf.unset("spark.sql.adaptive.enabled")