"""
Main job runner for Phase 4 marts pipeline.

This job builds reporting-ready dimension and fact tables
from the PostgreSQL staging schema.
"""

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType
)

from src.utils.spark import get_spark_session
from src.config.mart_tables import MART_BUILD_ORDER
from src.transform.marts_builder import run_marts_pipeline


def create_results_dataframe(spark, results):
    """
    Convert Python list of mart results into a Spark DataFrame.

    Explicit schema prevents:
    PySparkValueError: [CANNOT_DETERMINE_TYPE]
    """

    results_schema = StructType([
        StructField("mart_name", StringType(), True),
        StructField("status", StringType(), True),
        StructField("rows_read", IntegerType(), True),
        StructField("rows_inserted", IntegerType(), True),
        StructField("error_message", StringType(), True)
    ])

    return spark.createDataFrame(results, schema=results_schema)


def main():
    """
    Run the Phase 4 marts pipeline.
    """

    spark = get_spark_session("Olist Phase 4 Marts Pipeline")

    results = run_marts_pipeline(
        spark=spark,
        build_order=MART_BUILD_ORDER
    )

    results_df = create_results_dataframe(spark, results)

    print("Phase 4 marts pipeline summary:")
    results_df.show(truncate=False)

    return results_df


if __name__ == "__main__":
    main()