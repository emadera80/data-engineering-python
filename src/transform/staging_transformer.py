"""
Reusable config-driven raw-to-staging transformer.
"""

from typing import Dict, List, Tuple, Any
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number
from src.utils.rejected_records import write_rejected_records

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    when,
    current_timestamp,
    to_timestamp
)
from pyspark.sql.types import (
    IntegerType,
    DoubleType,
    DecimalType,
    StringType
)

from src.utils.postgres import read_postgres_table, write_postgres_table
from src.utils.audit import write_job_log


def clean_string_columns(df: DataFrame) -> DataFrame:
    """
    Trim all string columns and convert blank strings to null.
    """

    for column_name, data_type in df.dtypes:
        if data_type == "string":
            df = df.withColumn(column_name, trim(col(column_name)))
            df = df.withColumn(
                column_name,
                when(col(column_name) == "", None).otherwise(col(column_name))
            )

    return df


def apply_type_casts(df: DataFrame, cast_rules: Dict[str, str]) -> DataFrame:
    """
    Apply data type conversions using config rules.

    Supported types:
    - integer
    - double
    - timestamp
    - decimal(precision,scale)
    - string
    """

    for column_name, target_type in cast_rules.items():

        if column_name not in df.columns:
            print(f"WARNING: Column '{column_name}' not found. Skipping cast.")
            continue

        target_type = target_type.lower().strip()

        if target_type == "integer":
            df = df.withColumn(column_name, col(column_name).cast(IntegerType()))

        elif target_type == "double":
            df = df.withColumn(column_name, col(column_name).cast(DoubleType()))

        elif target_type == "timestamp":
            df = df.withColumn(column_name, to_timestamp(col(column_name)))

        elif target_type.startswith("decimal"):
            precision_scale = (
                target_type
                .replace("decimal", "")
                .replace("(", "")
                .replace(")", "")
            )

            precision, scale = precision_scale.split(",")

            df = df.withColumn(
                column_name,
                col(column_name).cast(DecimalType(int(precision), int(scale)))
            )

        elif target_type == "string":
            df = df.withColumn(column_name, col(column_name).cast(StringType()))

        else:
            print(
                f"WARNING: Unsupported target type '{target_type}' "
                f"for column '{column_name}'. Skipping cast."
            )

    return df


def split_valid_invalid(
    df: DataFrame,
    required_columns: List[str]
) -> Tuple[DataFrame, DataFrame]:
    """
    Split DataFrame into valid and invalid records.

    A record is valid when all required columns are not null.
    """

    if not required_columns:
        return df, df.limit(0)

    valid_condition = None

    for column_name in required_columns:

        if column_name not in df.columns:
            raise ValueError(f"Required column '{column_name}' does not exist in DataFrame.")

        condition = col(column_name).isNotNull()

        if valid_condition is None:
            valid_condition = condition
        else:
            valid_condition = valid_condition & condition

    valid_df = df.filter(valid_condition)
    invalid_df = df.filter(~valid_condition)

    return valid_df, invalid_df


def validate_dedupe_keys(df: DataFrame, dedupe_keys: List[str]) -> None:
    """
    Validate that dedupe key columns exist before deduplication.
    """

    missing_columns = [column_name for column_name in dedupe_keys if column_name not in df.columns]

    if missing_columns:
        raise ValueError(f"Missing dedupe key columns: {missing_columns}")
    
def get_duplicate_extra_records(
    df: DataFrame,
    dedupe_keys: List[str]
) -> DataFrame:
    """
    Return only extra duplicate rows based on dedupe keys.

    Example:
    If a key appears 3 times, Spark keeps 1 row and rejects 2 rows.
    """

    if not dedupe_keys:
        return df.limit(0)

    validate_dedupe_keys(df, dedupe_keys)

    if "_row_hash" in df.columns:
        order_columns = [col("_row_hash")]
    else:
        order_columns = [col(column_name) for column_name in df.columns]

    window_spec = Window.partitionBy(*dedupe_keys).orderBy(*order_columns)

    duplicate_df = (
        df
        .withColumn("_duplicate_rank", row_number().over(window_spec))
        .filter(col("_duplicate_rank") > 1)
        .drop("_duplicate_rank")
    )

    return duplicate_df


def transform_table(
    spark: SparkSession,
    table_name: str,
    config: Dict[str, Any],
    pipeline_name: str = "phase_3_staging_config_driven"
) -> Dict[str, Any]:
    """
    Generic raw-to-staging transformation.

    Steps:
    1. Read raw table from PostgreSQL
    2. Clean string columns
    3. Apply type casts
    4. Add staging metadata timestamp
    5. Split valid and invalid records
    6. Remove duplicates
    7. Write clean data to staging table
    8. Write audit log
    """

    source_table = config["source_table"]
    target_table = config["target_table"]
    required_columns = config.get("required_columns", [])
    dedupe_keys = config.get("dedupe_keys", [])
    cast_rules = config.get("cast_rules", {})

    print("=" * 80)
    print(f"Starting transformation: {table_name}")
    print(f"Source table: {source_table}")
    print(f"Target table: {target_table}")
    print("=" * 80)

    try:
        df = read_postgres_table(spark, source_table)
        rows_read = df.count()

        df = clean_string_columns(df)
        df = apply_type_casts(df, cast_rules)
        df = df.withColumn("_staged_at", current_timestamp())

        valid_df, invalid_df = split_valid_invalid(df, required_columns)

        invalid_count = invalid_df.count()

        if invalid_count > 0:
            write_rejected_records(
                df=invalid_df,
                pipeline_name=pipeline_name,
                source_table=source_table,
                target_table=target_table,
                rejection_type="REQUIRED_FIELD_VALIDATION",
                rejection_reason=f"Missing one or more required columns: {required_columns}",
                key_columns=dedupe_keys
            )

        if dedupe_keys:
            validate_dedupe_keys(valid_df, dedupe_keys)

            duplicate_df = get_duplicate_extra_records(
                df=valid_df,
                dedupe_keys=dedupe_keys
            )

            duplicate_count = duplicate_df.count()

            if duplicate_count > 0:
                write_rejected_records(
                    df=duplicate_df,
                    pipeline_name=pipeline_name,
                    source_table=source_table,
                    target_table=target_table,
                    rejection_type="DUPLICATE_KEY_VALIDATION",
                    rejection_reason=f"Duplicate key detected on columns: {dedupe_keys}",
                    key_columns=dedupe_keys
                )

            final_df = valid_df.dropDuplicates(dedupe_keys)

        else:
            duplicate_df = valid_df.limit(0)
            duplicate_count = 0
            final_df = valid_df.dropDuplicates()

        rows_inserted = final_df.count()
        rows_rejected = invalid_count + duplicate_count

        write_postgres_table(
            df=final_df,
            table_name=target_table,
            mode="overwrite"
        )

        write_job_log(
            spark=spark,
            pipeline_name=pipeline_name,
            source_name=source_table,
            target_table=target_table,
            status="SUCCESS",
            rows_read=rows_read,
            rows_inserted=rows_inserted,
            rows_rejected=rows_rejected,
            error_message=None
        )

        print(
            f"SUCCESS: {target_table} | "
            f"read={rows_read}, inserted={rows_inserted}, rejected={rows_rejected}"
        )

        return {
            "table_name": table_name,
            "source_table": source_table,
            "target_table": target_table,
            "status": "SUCCESS",
            "rows_read": rows_read,
            "rows_inserted": rows_inserted,
            "rows_rejected": rows_rejected,
            "error_message": None
        }

    except Exception as error:
        error_message = str(error)

        print(f"FAILED: {target_table}")
        print(error_message)

        write_job_log(
            spark=spark,
            pipeline_name=pipeline_name,
            source_name=source_table,
            target_table=target_table,
            status="FAILED",
            rows_read=0,
            rows_inserted=0,
            rows_rejected=0,
            error_message=error_message
        )

        return {
            "table_name": table_name,
            "source_table": source_table,
            "target_table": target_table,
            "status": "FAILED",
            "rows_read": 0,
            "rows_inserted": 0,
            "rows_rejected": 0,
            "error_message": error_message
        }


def run_staging_pipeline(
    spark: SparkSession,
    table_configs: Dict[str, Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """
    Run all configured staging transformations.
    """

    results = []

    for table_name, config in table_configs.items():
        result = transform_table(
            spark=spark,
            table_name=table_name,
            config=config
        )

        results.append(result)

    return results