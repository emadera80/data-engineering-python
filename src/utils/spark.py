"""
Spark session helper.
"""

from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "Olist PySpark ETL") -> SparkSession:
    """
    Create or return an existing SparkSession.

    The PostgreSQL JDBC driver is required so Spark can read from and write to PostgreSQL.
    """

    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.jars", "/home/jovyan/work/jars/postgresql-42.7.11.jar")
        .getOrCreate()
    )

    return spark