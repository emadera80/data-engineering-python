"""
PostgreSQL JDBC helpers for PySpark.
"""

import os
from pyspark.sql import DataFrame, SparkSession


def get_jdbc_url() -> str:
    """
    Build PostgreSQL JDBC URL.

    Inside Docker Compose:
    - Host is postgres
    - Port is 5432

    From DBeaver on your laptop:
    - Host is localhost
    - Port is 5433
    """

    postgres_host = os.getenv("POSTGRES_HOST", "postgres")
    postgres_port = os.getenv("POSTGRES_PORT", "5432")
    postgres_db = os.getenv("POSTGRES_DB", "olist_dw")

    return f"jdbc:postgresql://{postgres_host}:{postgres_port}/{postgres_db}"


def get_db_properties() -> dict:
    """
    Return PostgreSQL JDBC connection properties.
    """

    return {
        "user": os.getenv("POSTGRES_USER", "etl_user"),
        "password": os.getenv("POSTGRES_PASSWORD", "etl_password"),
        "driver": "org.postgresql.Driver"
    }


def read_postgres_table(spark: SparkSession, table_name: str) -> DataFrame:
    """
    Read a PostgreSQL table into a Spark DataFrame.
    """

    return (
        spark.read
        .jdbc(
            url=get_jdbc_url(),
            table=table_name,
            properties=get_db_properties()
        )
    )


def write_postgres_table(
    df: DataFrame,
    table_name: str,
    mode: str = "overwrite"
) -> None:
    """
    Write a Spark DataFrame to a PostgreSQL table.
    """

    (
        df.write
        .jdbc(
            url=get_jdbc_url(),
            table=table_name,
            mode=mode,
            properties=get_db_properties()
        )
    )