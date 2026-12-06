import pyspark.sql.functions as F

from config import (MAX_DISTANCE, MAX_DURATION_MIN, MAX_FARE, PERIOD_END, PERIOD_START,
                    RAW_TRIPS, SILVER_TRIPS, spark_path)
from jobs.spark_session import get_spark

# Единый стиль имён колонок: snake_case, без префикса tpep_
RENAME = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime",
    "RatecodeID": "rate_code_id",
    "PULocationID": "pickup_location_id",
    "DOLocationID": "dropoff_location_id",
    "Airport_fee": "airport_fee",
}

spark = get_spark()

# просто, чтобы видеть прогресс
def show_progress(stages, inflight_tasks, operation_id, done, **kwargs):
    if stages:
        total = sum(s.num_tasks for s in stages)
        completed = sum(s.num_completed_tasks for s in stages)
        print(f"\r  задачи: {completed}/{total}, выполняется: {inflight_tasks}", end="")
    if done:
        print("  ✓ готово")

spark.registerProgressHandler(show_progress)

# 1. Чтение сырых данных
raw = spark.read.parquet(spark_path(RAW_TRIPS))


# 2. Переименование + длительность поездки
trips = raw \
         .withColumnsRenamed(RENAME) \
         .withColumn("duration_min", (F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60)

# 3. Фильтры: удаляем ошибочные строки
clean = (trips
         # 1. только наш период
         .filter((F.col("pickup_datetime") >= PERIOD_START)
                 & (F.col("pickup_datetime") < PERIOD_END))
         # 2–3. высадка позже посадки и не дольше 6 часов
         .filter((F.col("duration_min") > 0)
                 & (F.col("duration_min") <= MAX_DURATION_MIN))
         # 4. без отрицательных сумм
         .filter((F.col("fare_amount") >= 0)
                 & (F.col("total_amount") >= 0)
                 & (F.col("tip_amount") >= 0))
         # 5–6. без нереальных выбросов
         .filter(F.col("fare_amount") <= MAX_FARE)
         .filter(F.col("trip_distance") <= MAX_DISTANCE))

# 4. Преобразования и новые колонки
silver = (clean
          # 0 пассажиров = "неизвестно" → NULL
          .withColumn("passenger_count",
                      F.when(F.col("passenger_count") == 0, F.lit(None))
                       .otherwise(F.col("passenger_count")))
          # флаги особых случаев
          .withColumn("is_flex_fare", F.col("payment_type") == 0)
          .withColumn("has_distance", F.col("trip_distance") > 0)
          # колонки для витрин
          .withColumn("duration_min", F.round("duration_min", 2))
          .withColumn("pickup_date", F.to_date("pickup_datetime"))
          .withColumn("pickup_hour", F.hour("pickup_datetime"))
          .withColumn("pickup_dow", F.dayofweek("pickup_datetime"))   # 1 = воскресенье … 7 = суббота
          .withColumn("pickup_month", F.date_format("pickup_datetime", "yyyy-MM")))

# 5. Запись в silver
# все строки одного месяца в одну партицию
silver \
    .repartition("pickup_month") \
    .write \
    .mode("overwrite") \
    .partitionBy("pickup_month") \
    .parquet(spark_path(SILVER_TRIPS))

# 6. Проверка результата
result = spark.read.parquet(spark_path(SILVER_TRIPS))

raw_count = raw.count()
silver_count = result.count()
removed = raw_count - silver_count

print(f"\nraw:     {raw_count:,}")
print(f"silver:  {silver_count:,}")
print(f"удалено: {removed:,} ({removed / raw_count:.2%})")

print("\n---- silver по месяцам ----")
result.groupBy("pickup_month").count().orderBy("pickup_month").show()

print("\n---- Схема silver ----")
result.printSchema()

