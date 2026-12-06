"""
Создание SparkSession для всех задач проекта.
"""

from pyspark.sql import SparkSession

from config import SPARK_REMOTE


def get_spark() -> SparkSession:
    return SparkSession.builder.remote(SPARK_REMOTE).getOrCreate()
