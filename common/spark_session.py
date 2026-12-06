"""
Создание SparkSession для всех задач проекта.
"""
from pyspark.sql import SparkSession

from common.progress import show_progress
from config import SPARK_REMOTE


def get_spark(progress: bool = True) -> SparkSession:
    """Подключение к Spark Connect. По умолчанию прогресс выводится в консоль."""
    spark = SparkSession.builder.remote(SPARK_REMOTE).getOrCreate()
    if progress:
        spark.registerProgressHandler(show_progress)
    return spark