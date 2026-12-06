from pyspark.sql import DataFrame, SparkSession

from config import RAW_ZONES, SILVER_TRIPS, ZONES_SCHEMA, spark_path


def read_zones(spark: SparkSession) -> DataFrame:
    """
    Справочник районов NYC с явной схемой.
    """
    return (spark.read
            .option("header", True)
            .schema(ZONES_SCHEMA)
            .csv(spark_path(RAW_ZONES)))


def read_silver_trips(spark: SparkSession) -> DataFrame:
    """
    Очищенные поездки (слой silver).
    """
    return spark.read.parquet(spark_path(SILVER_TRIPS))
