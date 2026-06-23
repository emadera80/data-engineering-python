"""
Audit logging helpers.
"""

from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    TimestampType
)

from src.utils.postgres import write_postgres_table


def write_job_log(
    spark: SparkSession,
    pipeline_name: str,
    source_name: str,
    target_table: str,
    status: str,
    rows_read: int,
    rows_inserted: int,
    rows_rejected: int,
    error_message: str = None
) -> None:
    """
    Write one ETL job result into audit.etl_job_log.
    """

    log_data = [{
        "pipeline_name": pipeline_name,
        "source_name": source_name,
        "target_table": target_table,
        "status": status,
        "started_at": datetime.now(),
        "ended_at": datetime.now(),
        "rows_read": int(rows_read),
        "rows_inserted": int(rows_inserted),
        "rows_updated": 0,
        "rows_rejected": int(rows_rejected),
        "error_message": error_message
    }]

    log_schema = StructType([
        StructField("pipeline_name", StringType(), True),
        StructField("source_name", StringType(), True),
        StructField("target_table", StringType(), True),
        StructField("status", StringType(), True),
        StructField("started_at", TimestampType(), True),
        StructField("ended_at", TimestampType(), True),
        StructField("rows_read", IntegerType(), True),
        StructField("rows_inserted", IntegerType(), True),
        StructField("rows_updated", IntegerType(), True),
        StructField("rows_rejected", IntegerType(), True),
        StructField("error_message", StringType(), True)
    ])

    log_df = spark.createDataFrame(log_data, schema=log_schema)

    write_postgres_table(
        df=log_df,
        table_name="audit.etl_job_log",
        mode="append"
    )