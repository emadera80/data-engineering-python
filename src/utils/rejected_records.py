"""
Rejected records helper.

This module writes invalid or duplicate records into
audit.rejected_records for review and troubleshooting.
"""

from typing import List

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    lit,
    current_timestamp,
    to_json,
    struct,
    concat_ws
)

from src.utils.postgres import write_postgres_table


def build_record_key(df: DataFrame, key_columns: List[str]):
    """
    Build a pipe-delimited record key from configured key columns.

    Example:
    order_id + order_item_id -> abc123||1
    """

    valid_key_columns = [
        column_name
        for column_name in key_columns
        if column_name in df.columns
    ]

    if not valid_key_columns:
        return lit(None).cast("string")

    return concat_ws(
        "||",
        *[col(column_name).cast("string") for column_name in valid_key_columns]
    )


def write_rejected_records(
    df: DataFrame,
    pipeline_name: str,
    source_table: str,
    target_table: str,
    rejection_type: str,
    rejection_reason: str,
    key_columns: List[str] = None
) -> int:
    """
    Write rejected records to audit.rejected_records.

    Parameters:
    - df: DataFrame containing rejected rows
    - pipeline_name: ETL pipeline name
    - source_table: source table being processed
    - target_table: target table being written
    - rejection_type: category of rejection
    - rejection_reason: human-readable reason
    - key_columns: optional list of columns used to identify the record

    Returns:
    - number of rejected records written
    """

    if key_columns is None:
        key_columns = []

    rejected_count = df.count()

    if rejected_count == 0:
        return 0

    original_columns = df.columns

    rejected_df = (
        df
        .select(
            lit(pipeline_name).alias("pipeline_name"),
            lit(source_table).alias("source_table"),
            lit(target_table).alias("target_table"),
            lit(rejection_type).alias("rejection_type"),
            lit(rejection_reason).alias("rejection_reason"),
            build_record_key(df, key_columns).alias("record_key"),
            to_json(
                struct(
                    *[col(column_name).alias(column_name) for column_name in original_columns]
                )
            ).alias("raw_record_json"),
            current_timestamp().alias("created_at")
        )
    )

    write_postgres_table(
        df=rejected_df,
        table_name="audit.rejected_records",
        mode="append"
    )

    print(
        f"Wrote {rejected_count} rejected records "
        f"for {source_table} into audit.rejected_records"
    )

    return rejected_count