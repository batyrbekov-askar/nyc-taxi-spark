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


# ── Эксперимент 1: broadcast join vs sort-merge join ────────
print("\n=== Эксперимент 1: JOIN ===")

# A. По умолчанию: Spark сам выберет broadcast (справочник < 10 МБ)
measure("A. broadcast join", join_query())

# B. Запрещаем broadcast: Spark вынужден делать sort-merge join
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
measure("B. sort-merge join", join_query())

# Возвращаем настройку по умолчанию (10 МБ)
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
