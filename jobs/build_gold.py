import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from config import (CARD_PAYMENT, GOLD_DAILY, GOLD_HOURLY, GOLD_TIPS, GOLD_ZONES,
                    RAW_ZONES, SILVER_TRIPS, spark_path)
from common.spark_session import get_spark

# Явная схема справочника: без inferSchema и лишнего прохода по файлу
ZONES_SCHEMA = "location_id INT, borough STRING, zone STRING, service_zone STRING"

def write_gold(df: DataFrame, relative_path: str) -> None:
    """
    Витрины маленькие, поэтому пишем каждую одним файлом
    """
    df \
        .coalesce(1) \
        .write \
        .mode("overwrite") \
        .parquet(spark_path(relative_path))
    print(f"[ok] записана витрина {relative_path}")

# Витрина 1: сводка по дням
def build_daily(trips: DataFrame) -> DataFrame:
    return (trips
            .groupBy("pickup_date")
            .agg(F.count("*").alias("trips"),
                 F.sum("total_amount").cast("decimal(14,2)").alias("revenue"),
                 F.avg("total_amount").cast("decimal(10,2)").alias("avg_check"),
                 F.round(F.avg("duration_min"), 1).alias("avg_duration_min"),
                 # среднее только по поездкам с известной дистанцией
                 F.round(F.avg(F.when(F.col("has_distance"), F.col("trip_distance"))), 2)
                  .alias("avg_distance"),
                 # доля Flex Fare в процентах
                 F.round(F.avg(F.col("is_flex_fare").cast("int")) * 100, 1)
                  .alias("flex_fare_pct"))
            .orderBy("pickup_date"))

# Витрина 2: спрос по дням недели и часам
def build_hourly(trips: DataFrame) -> DataFrame:
    return (trips
            .withColumn("day_name", F.date_format("pickup_datetime", "E"))   # Mon, Tue, ...
            .groupBy("pickup_dow", "day_name", "pickup_hour")
            .agg(F.count("*").alias("trips"),
                 F.round(F.avg("duration_min"), 1).alias("avg_duration_min"),
                 F.avg("total_amount").cast("decimal(10,2)").alias("avg_check"))
            .orderBy("pickup_dow", "pickup_hour"))

# Витрина 3: статистика по районам (JOIN)
def build_zones(trips: DataFrame, zones: DataFrame) -> DataFrame:
    pickup_zones = zones.withColumnRenamed("location_id", "pickup_location_id")

    enriched = trips.join(F.broadcast(pickup_zones), on="pickup_location_id", how="left")

    return (enriched
            .groupBy("borough", "zone")
            .agg(F.count("*").alias("trips"),
                 F.sum("total_amount").cast("decimal(14,2)").alias("revenue"),
                 F.avg("total_amount").cast("decimal(10,2)").alias("avg_check"),
                 F.round(F.avg("duration_min"), 1).alias("avg_duration_min"))
            .orderBy(F.desc("trips")))


# Витрина 4: чаевые по часам (только оплата картой)
def build_tips(trips: DataFrame) -> DataFrame:
    card = trips.filter((F.col("payment_type") == CARD_PAYMENT) & (F.col("fare_amount") > 0))
    return (card
            .groupBy("pickup_hour")
            .agg(F.count("*").alias("card_trips"),
                 F.avg("tip_amount").cast("decimal(10,2)").alias("avg_tip"),
                 F.round(F.sum("tip_amount") / F.sum("fare_amount") * 100, 1)
                  .alias("tip_pct"),
                 F.round(F.avg((F.col("tip_amount") > 0).cast("int")) * 100, 1)
                  .alias("with_tip_pct"))
            .orderBy("pickup_hour"))

# запускаем
spark = get_spark()

trips = spark.read.parquet(spark_path(SILVER_TRIPS))
zones = (spark.read
         .option("header", True)
         .schema(ZONES_SCHEMA)
         .csv(spark_path(RAW_ZONES)))

marts = {
    GOLD_DAILY: build_daily(trips),
    GOLD_HOURLY: build_hourly(trips),
    GOLD_ZONES: build_zones(trips, zones),
    GOLD_TIPS: build_tips(trips),
}

for path, df in marts.items():
    write_gold(df, path)

# Проверка: первые строки каждой витрины
for path in marts:
    print(f"\n---- {path} ----")
    spark \
        .read \
        .parquet(spark_path(path)) \
        .show(10, truncate=False)