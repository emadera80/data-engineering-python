"""
Reusable PySpark data quality validation framework.
"""

from datetime import datetime
from typing import Dict, Any, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    expr,
    sum as spark_sum
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType
)

from src.utils.postgres import read_postgres_table, write_postgres_table
from src.utils.audit import write_job_log


PIPELINE_NAME = "phase_5_data_quality"


def make_result(
    rule: Dict[str, Any],
    table_name: str,
    rows_checked: int,
    failed_rows: int,
    error_message: str = None
) -> Dict[str, Any]:
    """
    Create a standardized data quality result record.
    """

    status = "PASS" if failed_rows == 0 and error_message is None else "FAIL"

    return {
        "pipeline_name": PIPELINE_NAME,
        "rule_name": rule.get("rule_name"),
        "rule_type": rule.get("rule_type"),
        "table_name": table_name,
        "column_name": rule.get("column_name"),
        "severity": rule.get("severity", "ERROR"),
        "status": status,
        "rows_checked": int(rows_checked),
        "failed_rows": int(failed_rows),
        "error_message": error_message,
        "created_at": datetime.now()
    }


def create_results_dataframe(
    spark: SparkSession,
    results: List[Dict[str, Any]]
) -> DataFrame:
    """
    Convert Python validation results to a Spark DataFrame.

    Explicit schema avoids PySpark type inference issues.
    """

    schema = StructType([
        StructField("pipeline_name", StringType(), True),
        StructField("rule_name", StringType(), True),
        StructField("rule_type", StringType(), True),
        StructField("table_name", StringType(), True),
        StructField("column_name", StringType(), True),
        StructField("severity", StringType(), True),
        StructField("status", StringType(), True),
        StructField("rows_checked", LongType(), True),
        StructField("failed_rows", LongType(), True),
        StructField("error_message", StringType(), True),
        StructField("created_at", TimestampType(), True)
    ])

    return spark.createDataFrame(results, schema=schema)


def validate_column_exists(df: DataFrame, column_name: str) -> None:
    """
    Raise an error if a required validation column does not exist.
    """

    if column_name not in df.columns:
        raise ValueError(f"Column '{column_name}' does not exist.")


def validate_columns_exist(df: DataFrame, columns: List[str]) -> None:
    """
    Raise an error if any required validation columns do not exist.
    """

    missing_columns = [column_name for column_name in columns if column_name not in df.columns]

    if missing_columns:
        raise ValueError(f"Missing columns: {missing_columns}")


def run_row_count_min_rule(spark: SparkSession, rule: Dict[str, Any]) -> Dict[str, Any]:
    """
    Validate that a table has at least N rows.
    """

    table_name = rule["table_name"]
    min_count = int(rule.get("min_count", 1))

    df = read_postgres_table(spark, table_name)
    rows_checked = df.count()

    failed_rows = 0 if rows_checked >= min_count else 1

    error_message = None
    if failed_rows > 0:
        error_message = f"Table has {rows_checked} rows. Expected at least {min_count}."

    return make_result(
        rule=rule,
        table_name=table_name,
        rows_checked=rows_checked,
        failed_rows=failed_rows,
        error_message=error_message
    )


def run_not_null_rule(spark: SparkSession, rule: Dict[str, Any]) -> Dict[str, Any]:
    """
    Validate that a column has no null values.
    """

    table_name = rule["table_name"]
    column_name = rule["column_name"]

    df = read_postgres_table(spark, table_name)
    validate_column_exists(df, column_name)

    rows_checked = df.count()
    failed_rows = df.filter(col(column_name).isNull()).count()

    return make_result(
        rule=rule,
        table_name=table_name,
        rows_checked=rows_checked,
        failed_rows=failed_rows
    )


def run_unique_key_rule(spark: SparkSession, rule: Dict[str, Any]) -> Dict[str, Any]:
    """
    Validate that a key or composite key is unique.
    """

    table_name = rule["table_name"]
    columns = rule["columns"]

    df = read_postgres_table(spark, table_name)
    validate_columns_exist(df, columns)

    rows_checked = df.count()

    duplicate_groups = (
        df
        .groupBy(*columns)
        .count()
        .filter(col("count") > 1)
    )

    duplicate_extra_rows = (
        duplicate_groups
        .select(spark_sum(col("count") - lit(1)).alias("failed_rows"))
        .collect()[0]["failed_rows"]
    )

    failed_rows = int(duplicate_extra_rows or 0)

    return make_result(
        rule=rule,
        table_name=table_name,
        rows_checked=rows_checked,
        failed_rows=failed_rows
    )


def run_accepted_values_rule(spark: SparkSession, rule: Dict[str, Any]) -> Dict[str, Any]:
    """
    Validate that a column only contains accepted values.
    Nulls are ignored by this rule.
    """

    table_name = rule["table_name"]
    column_name = rule["column_name"]
    accepted_values = rule["accepted_values"]

    df = read_postgres_table(spark, table_name)
    validate_column_exists(df, column_name)

    rows_checked = df.count()

    failed_rows = (
        df
        .filter(
            col(column_name).isNotNull()
            & (~col(column_name).isin(accepted_values))
        )
        .count()
    )

    return make_result(
        rule=rule,
        table_name=table_name,
        rows_checked=rows_checked,
        failed_rows=failed_rows
    )


def run_value_range_rule(spark: SparkSession, rule: Dict[str, Any]) -> Dict[str, Any]:
    """
    Validate that numeric values are within an allowed range.
    Nulls are ignored by this rule.
    """

    table_name = rule["table_name"]
    column_name = rule["column_name"]
    min_value = rule.get("min_value")
    max_value = rule.get("max_value")

    df = read_postgres_table(spark, table_name)
    validate_column_exists(df, column_name)

    rows_checked = df.count()

    condition = col(column_name).isNotNull()

    if min_value is not None:
        condition = condition & (col(column_name) < lit(min_value))

    if max_value is not None:
        if min_value is not None:
            condition = condition | (
                col(column_name).isNotNull()
                & (col(column_name) > lit(max_value))
            )
        else:
            condition = condition & (col(column_name) > lit(max_value))

    failed_rows = df.filter(condition).count()

    return make_result(
        rule=rule,
        table_name=table_name,
        rows_checked=rows_checked,
        failed_rows=failed_rows
    )


def run_non_negative_rule(spark: SparkSession, rule: Dict[str, Any]) -> Dict[str, Any]:
    """
    Validate that a numeric column is not negative.
    Nulls are ignored by this rule.
    """

    table_name = rule["table_name"]
    column_name = rule["column_name"]

    df = read_postgres_table(spark, table_name)
    validate_column_exists(df, column_name)

    rows_checked = df.count()

    failed_rows = (
        df
        .filter(
            col(column_name).isNotNull()
            & (col(column_name) < lit(0))
        )
        .count()
    )

    return make_result(
        rule=rule,
        table_name=table_name,
        rows_checked=rows_checked,
        failed_rows=failed_rows
    )


def run_foreign_key_rule(spark: SparkSession, rule: Dict[str, Any]) -> Dict[str, Any]:
    """
    Validate that child key values exist in a parent table.

    Example:
    staging.olist_orders.customer_id
    must exist in
    staging.olist_customers.customer_id
    """

    child_table = rule["child_table"]
    parent_table = rule["parent_table"]
    child_columns = rule["child_columns"]
    parent_columns = rule["parent_columns"]

    if len(child_columns) != len(parent_columns):
        raise ValueError("child_columns and parent_columns must have the same length.")

    child_df = read_postgres_table(spark, child_table)
    parent_df = read_postgres_table(spark, parent_table)

    validate_columns_exist(child_df, child_columns)
    validate_columns_exist(parent_df, parent_columns)

    rows_checked = child_df.count()

    child_non_null = child_df
    for child_column in child_columns:
        child_non_null = child_non_null.filter(col(child_column).isNotNull())

    child_alias = child_non_null.alias("child")
    parent_alias = parent_df.select(*parent_columns).dropDuplicates().alias("parent")

    join_condition = None

    for child_column, parent_column in zip(child_columns, parent_columns):
        current_condition = col(f"child.{child_column}") == col(f"parent.{parent_column}")

        if join_condition is None:
            join_condition = current_condition
        else:
            join_condition = join_condition & current_condition

    failed_rows = (
        child_alias
        .join(parent_alias, join_condition, "left_anti")
        .count()
    )

    rule_for_result = dict(rule)
    rule_for_result["table_name"] = child_table
    rule_for_result["column_name"] = ",".join(child_columns)

    return make_result(
        rule=rule_for_result,
        table_name=child_table,
        rows_checked=rows_checked,
        failed_rows=failed_rows
    )


def run_expression_rule(spark: SparkSession, rule: Dict[str, Any]) -> Dict[str, Any]:
    """
    Validate a custom SQL-style Spark expression.

    The expression should represent valid records.
    Failed rows are rows where the expression is false or null.
    """

    table_name = rule["table_name"]
    condition = rule["condition"]

    df = read_postgres_table(spark, table_name)
    rows_checked = df.count()

    valid_condition = expr(condition)

    failed_rows = (
        df
        .filter((~valid_condition) | valid_condition.isNull())
        .count()
    )

    return make_result(
        rule=rule,
        table_name=table_name,
        rows_checked=rows_checked,
        failed_rows=failed_rows
    )


RULE_RUNNERS = {
    "row_count_min": run_row_count_min_rule,
    "not_null": run_not_null_rule,
    "unique_key": run_unique_key_rule,
    "accepted_values": run_accepted_values_rule,
    "value_range": run_value_range_rule,
    "non_negative": run_non_negative_rule,
    "foreign_key": run_foreign_key_rule,
    "expression": run_expression_rule
}


def run_single_rule(spark: SparkSession, rule: Dict[str, Any]) -> Dict[str, Any]:
    """
    Run one data quality rule.
    """

    rule_type = rule["rule_type"]
    runner = RULE_RUNNERS.get(rule_type)

    if runner is None:
        raise ValueError(f"Unsupported rule_type: {rule_type}")

    try:
        return runner(spark, rule)

    except Exception as error:
        table_name = (
            rule.get("table_name")
            or rule.get("child_table")
            or "UNKNOWN"
        )

        return make_result(
            rule=rule,
            table_name=table_name,
            rows_checked=0,
            failed_rows=1,
            error_message=str(error)
        )


def run_dq_pipeline(
    spark: SparkSession,
    dq_rules: List[Dict[str, Any]]
) -> DataFrame:
    """
    Run all configured data quality rules and write results to PostgreSQL.
    """

    results = []

    for rule in dq_rules:
        print("=" * 100)
        print(f"Running DQ rule: {rule['rule_name']}")
        print("=" * 100)

        result = run_single_rule(spark, rule)

        print(
            f"{result['status']}: {result['rule_name']} | "
            f"checked={result['rows_checked']} | failed={result['failed_rows']}"
        )

        results.append(result)

    results_df = create_results_dataframe(spark, results)

    write_postgres_table(
        df=results_df,
        table_name="audit.dq_validation_results",
        mode="append"
    )

    total_rules = len(results)
    failed_rules = len([result for result in results if result["status"] == "FAIL"])
    passed_rules = total_rules - failed_rules

    final_status = "SUCCESS" if failed_rules == 0 else "FAILED"

    write_job_log(
        spark=spark,
        pipeline_name=PIPELINE_NAME,
        source_name="staging_and_marts",
        target_table="audit.dq_validation_results",
        status=final_status,
        rows_read=total_rules,
        rows_inserted=passed_rules,
        rows_rejected=failed_rules,
        error_message=None if failed_rules == 0 else f"{failed_rules} DQ rule(s) failed."
    )

    return results_df