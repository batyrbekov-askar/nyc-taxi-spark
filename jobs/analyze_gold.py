import pyspark.sql.functions as F

from common.spark_session import get_spark
from config import GOLD_DAILY, GOLD_HOURLY, GOLD_TIPS, GOLD_ZONES, spark_path

spark = get_spark(progress=False)

daily = spark.read.parquet(spark_path(GOLD_DAILY))
hourly = spark.read.parquet(spark_path(GOLD_HOURLY))
zones = spark.read.parquet(spark_path(GOLD_ZONES))
tips = spark.read.parquet(spark_path(GOLD_TIPS))

print("\n---- Схема zone_stats ----")
zones.printSchema()

print("\n1. Самые загруженные и самые тихие дни")
daily \
    .orderBy(F.desc("trips")) \
    .select("pickup_date", "trips", "revenue") \
    .show(3)

daily \
    .orderBy("trips") \
    .select("pickup_date", "trips", "revenue") \
    .show(3)

print("\n2. Поездки по дням недели")
hourly \
    .groupBy("pickup_dow", "day_name") \
    .agg(F.sum("trips").alias("trips")) \
    .orderBy("pickup_dow") \
    .show()

print("\n3. Самые загруженные часы (все дни вместе)")
hourly \
    .groupBy("pickup_hour") \
    .agg(F.sum("trips").alias("trips")) \
    .orderBy(F.desc("trips")) \
    .show(5)

print("\n4. Топ-5 районов по выручке")
zones \
    .orderBy(F.desc("revenue")) \
    .show(5, truncate=False)

print("\n5. Когда оставляют самые щедрые чаевые (% от тарифа)")
tips \
    .orderBy(F.desc("tip_pct")) \
    .show(5)