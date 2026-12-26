"""Session Spark locale partagée."""
import os
import sys

from pyspark.sql import SparkSession


def get_spark(app: str, packages: str | None = None) -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    builder = (SparkSession.builder.appName(app).master(os.getenv("SPARK_MASTER", "local[2]"))
               .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.ui.enabled", "false"))
    if packages:
        builder = builder.config("spark.jars.packages", packages)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
