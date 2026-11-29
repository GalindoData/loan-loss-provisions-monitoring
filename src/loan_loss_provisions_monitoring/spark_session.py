"""Shared SparkSession factory so every job runs with the same settings."""

from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    spark = (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        # Overwrite only the partitions being written (makes reruns idempotent).
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "America/Mexico_City")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
