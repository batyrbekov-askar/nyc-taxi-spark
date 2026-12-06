import pyspark.sql.functions as F
from config import RAW_TRIPS, RAW_ZONES, spark_path
from common.spark_session import get_spark

spark = get_spark()

# 1. Чтение / Read
trips = spark.read.parquet(spark_path(RAW_TRIPS)) # /data/raw/trips
zones = (spark.read
         .option("header", True)
         .option("inferSchema", True)
         .csv(spark_path(RAW_ZONES)))

# 2. Схема и примеры строк
print("\n ----Схема trips----")
trips.printSchema()
trips.show(5, truncate=False)

print("\n ----Схема zones----")
zones.printSchema()
zones.show(5, truncate=False)

# 3. Объем данных
print(f"\nСтрок в trips: {trips.count():,}") # 9 554 778
print(f"\nСтрок в zones: {zones.count():,}") # 265


# 4. Как данные разбиты на партиции
print("\n----Строк в каждой партиции----")
trips\
    .groupBy(F.spark_partition_id().alias("partition"))\
    .count()\
    .orderBy("partition")\
    .withColumn("count", F.format_number("count", 0))\
    .show(50)
# 2 964 624 January
# 3 007 526 February
# 2 097 152 March_1
# 1 485 476 March_2
# в партицию 2 попали ровно два блока марта, а в партицию 3 — всё остальное.

# 5. Диапозон дат
print("\n----Диапозон дат посадки----")
trips.select(
    F.min("tpep_pickup_datetime").alias("min_pickup"),
    F.max("tpep_pickup_datetime").alias("max_pickup"),
).show(truncate=False)
# данные за 2024 год, а минимальная дата — 2002-й.  Очень странно

# 5.1. Сколько поездок по месяцам (по дате посадки)
print("\n----Поездки по месяцам----")
trips\
    .groupBy(F.date_format("tpep_pickup_datetime", "yyyy-MM").alias("month"))\
    .count()\
    .orderBy("month")\
    .show(50)

# 6. Пропуски (NULL-values) по каждой колонке
print("\n----NULL по колонкам----")
trips.select(
    [
        F.sum(F.col(c).isNull().cast("int")).alias(c)
        for c in trips.columns
    ])\
    .show(vertical=True)

# 6.1. Что за строки с пустым passenger_count?
print("\n----Строки с NULL в passenger_count----")
nulls = trips.filter(F.col("passenger_count").isNull())

nulls\
    .groupBy("VendorID", "payment_type")\
    .count()\
    .orderBy(F.desc("count"))\
    .show()

nulls.show(5, truncate=False)

# 7. Аномалии: физически невозможные или подозрительные значения
print("\n----Аномалии----")
trips.select(
    F.sum(F.when(F.col("trip_distance") <= 0, 1).otherwise(0)).alias("distance_<=0"),
    F.sum(F.when(F.col("trip_distance") > 100, 1).otherwise(0)).alias("distance_>100"),
    F.sum(F.when(F.col("fare_amount") < 0, 1).otherwise(0)).alias("fare_<0"),
    F.sum(F.when(F.col("total_amount") < 0, 1).otherwise(0)).alias("total_<0"),
    F.sum(F.when(F.col("passenger_count") == 0, 1).otherwise(0)).alias("passengers_=0"),
    F.sum(F.when(F.col("tpep_dropoff_datetime") <= F.col("tpep_pickup_datetime"), 1).otherwise(0)).alias("dropoff_<=_pickup"),
    F.sum(F.when((F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) > 6 * 3600, 1).otherwise(0)).alias("duration_>6h"),
)\
    .show(vertical=True)

# 8. Базовая статистика
print("\n----Статистика----")
trips.select(
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "total_amount",
    "passenger_count"
) \
    .summary("count", "min", "25%", "50%", "75%", "max") \
    .show()

# 8.1. Сколько поездок с очень большой суммой?
print("\n---- Дорогие поездки ----")
trips.select(
     F.sum(F.when(F.col("fare_amount") > 200, 1).otherwise(0)).alias("fare_>200"),
     F.sum(F.when(F.col("fare_amount") > 500, 1).otherwise(0)).alias("fare_>500"),
     F.sum(F.when(F.col("fare_amount") > 1000, 1).otherwise(0)).alias("fare_>1000"),
     F.sum(F.when(F.col("tip_amount") < 0, 1).otherwise(0)).alias("tip_<0"),
) \
    .show(vertical=True)