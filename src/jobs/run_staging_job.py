"""
Main job runner for Phase 3 staging pipeline.

This file can be called from a notebook or eventually with spark-submit.
"""

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType
)

from src.utils.spark import get_spark_session
from src.config.staging_tables import STAGING_TABLE_CONFIGS
from src.transform.staging_transformer import run_staging_pipeline


def create_results_dataframe(spark, results):
    """
    Convert Python list of result dictionaries into a Spark DataFrame.

    Explicit schema prevents:
    PySparkValueError: [CANNOT_DETERMINE_TYPE]
    """

    results_schema = StructType([
        StructField("table_name", StringType(), True),
        StructField("source_table", StringType(), True),
        StructField("target_table", StringType(), True),
        StructField("status", StringType(), True),
        StructField("rows_read", IntegerType(), True),
        StructField("rows_inserted", IntegerType(), True),
        StructField("rows_rejected", IntegerType(), True),
        StructField("error_message", StringType(), True)
    ])

    return spark.createDataFrame(results, schema=results_schema)


def main():
    """
    Run the full Phase 3 staging pipeline.
    """

    spark = get_spark_session("Olist Phase 3 Staging Pipeline")

    results = run_staging_pipeline(
        spark=spark,
        table_configs=STAGING_TABLE_CONFIGS
    )

    results_df = create_results_dataframe(spark, results)

    print("Phase 3 staging pipeline summary:")
    results_df.show(truncate=False)

    return results_df


if __name__ == "__main__":
    main()