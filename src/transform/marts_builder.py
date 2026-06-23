"""
PySpark marts layer builder.

This module builds reporting-ready dimensional and fact tables
from the staging schema and writes them to the marts schema.
"""

from typing import Dict, Any, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    current_timestamp,
    to_date,
    date_format,
    datediff,
    when,
    year,
    month,
    quarter,
    weekofyear,
    dayofmonth,
    dayofweek,
    dayofyear,
    concat_ws,
    coalesce,
    min as spark_min,
    max as spark_max
)
from pyspark.sql.types import IntegerType, DecimalType

from src.utils.postgres import read_postgres_table, write_postgres_table
from src.utils.audit import write_job_log


PIPELINE_NAME = "phase_4_marts"


def date_key(column_name: str):
    """
    Convert timestamp/date column into integer date key.

    Example:
    2018-01-15 -> 20180115
    """

    return date_format(to_date(col(column_name)), "yyyyMMdd").cast(IntegerType())


def add_mart_metadata(df: DataFrame) -> DataFrame:
    """
    Add common marts metadata column.
    """

    return df.withColumn("_mart_created_at", current_timestamp())


def write_mart(
    spark: SparkSession,
    df: DataFrame,
    target_table: str,
    source_name: str,
    rows_read: int
) -> Dict[str, Any]:
    """
    Write a mart DataFrame to PostgreSQL and audit the result.
    """

    rows_inserted = df.count()

    write_postgres_table(
        df=df,
        table_name=target_table,
        mode="overwrite"
    )

    write_job_log(
        spark=spark,
        pipeline_name=PIPELINE_NAME,
        source_name=source_name,
        target_table=target_table,
        status="SUCCESS",
        rows_read=rows_read,
        rows_inserted=rows_inserted,
        rows_rejected=0,
        error_message=None
    )

    print(f"SUCCESS: {target_table} | rows_inserted={rows_inserted}")

    return {
        "mart_name": target_table,
        "status": "SUCCESS",
        "rows_read": rows_read,
        "rows_inserted": rows_inserted,
        "error_message": None
    }


def build_dim_customers(spark: SparkSession) -> Dict[str, Any]:
    """
    Build customer dimension.

    Grain:
    One row per customer_id.
    """

    source_table = "staging.olist_customers"
    target_table = "marts.dim_customers"

    customers = read_postgres_table(spark, source_table)
    rows_read = customers.count()

    df = (
        customers
        .select(
            "customer_id",
            "customer_unique_id",
            col("customer_zip_code_prefix").alias("customer_zip_code_prefix"),
            col("customer_city").alias("customer_city"),
            col("customer_state").alias("customer_state")
        )
        .dropDuplicates(["customer_id"])
    )

    df = add_mart_metadata(df)

    return write_mart(
        spark=spark,
        df=df,
        target_table=target_table,
        source_name=source_table,
        rows_read=rows_read
    )


def build_dim_products(spark: SparkSession) -> Dict[str, Any]:
    """
    Build product dimension.

    Grain:
    One row per product_id.
    """

    products_table = "staging.olist_products"
    translation_table = "staging.product_category_name_translation"
    target_table = "marts.dim_products"

    products = read_postgres_table(spark, products_table)
    translations = read_postgres_table(spark, translation_table)

    rows_read = products.count()

    df = (
        products
        .join(
            translations,
            on="product_category_name",
            how="left"
        )
        .select(
            "product_id",
            "product_category_name",
            "product_category_name_english",
            col("product_name_lenght").alias("product_name_length"),
            col("product_description_lenght").alias("product_description_length"),
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm"
        )
        .dropDuplicates(["product_id"])
    )

    df = add_mart_metadata(df)

    return write_mart(
        spark=spark,
        df=df,
        target_table=target_table,
        source_name=f"{products_table}, {translation_table}",
        rows_read=rows_read
    )


def build_dim_sellers(spark: SparkSession) -> Dict[str, Any]:
    """
    Build seller dimension.

    Grain:
    One row per seller_id.
    """

    source_table = "staging.olist_sellers"
    target_table = "marts.dim_sellers"

    sellers = read_postgres_table(spark, source_table)
    rows_read = sellers.count()

    df = (
        sellers
        .select(
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state"
        )
        .dropDuplicates(["seller_id"])
    )

    df = add_mart_metadata(df)

    return write_mart(
        spark=spark,
        df=df,
        target_table=target_table,
        source_name=source_table,
        rows_read=rows_read
    )


def build_dim_dates(spark: SparkSession) -> Dict[str, Any]:
    """
    Build date dimension using all important order date columns.

    Grain:
    One row per calendar date.
    """

    source_table = "staging.olist_orders"
    target_table = "marts.dim_dates"

    orders = read_postgres_table(spark, source_table)
    rows_read = orders.count()

    date_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    ]

    date_df = None

    for column_name in date_columns:
        current_date_df = (
            orders
            .select(to_date(col(column_name)).alias("calendar_date"))
            .where(col(column_name).isNotNull())
        )

        if date_df is None:
            date_df = current_date_df
        else:
            date_df = date_df.unionByName(current_date_df)

    bounds = (
        date_df
        .where(col("calendar_date").isNotNull())
        .agg(
            spark_min("calendar_date").alias("min_date"),
            spark_max("calendar_date").alias("max_date")
        )
        .collect()[0]
    )

    min_date = bounds["min_date"]
    max_date = bounds["max_date"]

    if min_date is None or max_date is None:
        raise ValueError("Could not determine date range for marts.dim_dates.")

    calendar_df = spark.sql(
        f"""
        SELECT explode(
            sequence(
                to_date('{min_date}'),
                to_date('{max_date}'),
                interval 1 day
            )
        ) AS calendar_date
        """
    )

    df = (
        calendar_df
        .select(
            date_format(col("calendar_date"), "yyyyMMdd").cast(IntegerType()).alias("date_key"),
            "calendar_date",
            year("calendar_date").alias("year"),
            quarter("calendar_date").alias("quarter"),
            month("calendar_date").alias("month"),
            date_format("calendar_date", "MMMM").alias("month_name"),
            weekofyear("calendar_date").alias("week_of_year"),
            dayofmonth("calendar_date").alias("day_of_month"),
            dayofweek("calendar_date").alias("day_of_week"),
            dayofyear("calendar_date").alias("day_of_year"),
            date_format("calendar_date", "EEEE").alias("day_name"),
            when(dayofweek("calendar_date").isin(1, 7), lit(True)).otherwise(lit(False)).alias("is_weekend")
        )
    )

    df = add_mart_metadata(df)

    return write_mart(
        spark=spark,
        df=df,
        target_table=target_table,
        source_name=source_table,
        rows_read=rows_read
    )


def build_fact_orders(spark: SparkSession) -> Dict[str, Any]:
    """
    Build order fact table.

    Grain:
    One row per order_id.
    """

    source_table = "staging.olist_orders"
    target_table = "marts.fact_orders"

    orders = read_postgres_table(spark, source_table)
    rows_read = orders.count()

    df = (
        orders
        .select(
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date"
        )
        .withColumn("order_purchase_date_key", date_key("order_purchase_timestamp"))
        .withColumn("order_approved_date_key", date_key("order_approved_at"))
        .withColumn("order_delivered_carrier_date_key", date_key("order_delivered_carrier_date"))
        .withColumn("order_delivered_customer_date_key", date_key("order_delivered_customer_date"))
        .withColumn("order_estimated_delivery_date_key", date_key("order_estimated_delivery_date"))
        .withColumn(
            "delivery_days",
            datediff(
                to_date(col("order_delivered_customer_date")),
                to_date(col("order_purchase_timestamp"))
            )
        )
        .withColumn(
            "estimated_delivery_days",
            datediff(
                to_date(col("order_estimated_delivery_date")),
                to_date(col("order_purchase_timestamp"))
            )
        )
        .withColumn(
            "is_delivered_on_time",
            when(
                col("order_delivered_customer_date").isNull(),
                None
            ).when(
                col("order_delivered_customer_date") <= col("order_estimated_delivery_date"),
                lit(True)
            ).otherwise(lit(False))
        )
        .dropDuplicates(["order_id"])
    )

    df = add_mart_metadata(df)

    return write_mart(
        spark=spark,
        df=df,
        target_table=target_table,
        source_name=source_table,
        rows_read=rows_read
    )


def build_fact_order_items(spark: SparkSession) -> Dict[str, Any]:
    """
    Build order item fact table.

    Grain:
    One row per order_id + order_item_id.
    """

    items_table = "staging.olist_order_items"
    orders_table = "staging.olist_orders"
    target_table = "marts.fact_order_items"

    items = read_postgres_table(spark, items_table)
    orders = read_postgres_table(spark, orders_table)

    rows_read = items.count()

    orders_small = orders.select(
        "order_id",
        "order_purchase_timestamp"
    )

    df = (
        items
        .join(orders_small, on="order_id", how="left")
        .select(
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "order_purchase_timestamp",
            "price",
            "freight_value"
        )
        .withColumn("shipping_limit_date_key", date_key("shipping_limit_date"))
        .withColumn("order_purchase_date_key", date_key("order_purchase_timestamp"))
        .withColumn(
            "item_total_value",
            (
                coalesce(col("price"), lit(0).cast(DecimalType(12, 2))) +
                coalesce(col("freight_value"), lit(0).cast(DecimalType(12, 2)))
            ).cast(DecimalType(12, 2))
        )
        .dropDuplicates(["order_id", "order_item_id"])
    )

    df = add_mart_metadata(df)

    return write_mart(
        spark=spark,
        df=df,
        target_table=target_table,
        source_name=f"{items_table}, {orders_table}",
        rows_read=rows_read
    )


def build_fact_payments(spark: SparkSession) -> Dict[str, Any]:
    """
    Build payment fact table.

    Grain:
    One row per order_id + payment_sequential.
    """

    payments_table = "staging.olist_order_payments"
    orders_table = "staging.olist_orders"
    target_table = "marts.fact_payments"

    payments = read_postgres_table(spark, payments_table)
    orders = read_postgres_table(spark, orders_table)

    rows_read = payments.count()

    orders_small = orders.select(
        "order_id",
        "order_purchase_timestamp"
    )

    df = (
        payments
        .join(orders_small, on="order_id", how="left")
        .select(
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
            "order_purchase_timestamp"
        )
        .withColumn("order_purchase_date_key", date_key("order_purchase_timestamp"))
        .dropDuplicates(["order_id", "payment_sequential"])
    )

    df = add_mart_metadata(df)

    return write_mart(
        spark=spark,
        df=df,
        target_table=target_table,
        source_name=f"{payments_table}, {orders_table}",
        rows_read=rows_read
    )


def build_fact_reviews(spark: SparkSession) -> Dict[str, Any]:
    """
    Build review fact table.

    Grain:
    One row per review_id + order_id.
    """

    source_table = "staging.olist_order_reviews"
    target_table = "marts.fact_reviews"

    reviews = read_postgres_table(spark, source_table)
    rows_read = reviews.count()

    df = (
        reviews
        .select(
            "review_id",
            "order_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp"
        )
        .withColumn("review_creation_date_key", date_key("review_creation_date"))
        .withColumn("review_answer_date_key", date_key("review_answer_timestamp"))
        .withColumn(
            "review_response_days",
            datediff(
                to_date(col("review_answer_timestamp")),
                to_date(col("review_creation_date"))
            )
        )
        .dropDuplicates(["review_id", "order_id"])
    )

    df = add_mart_metadata(df)

    return write_mart(
        spark=spark,
        df=df,
        target_table=target_table,
        source_name=source_table,
        rows_read=rows_read
    )


MART_BUILDERS = {
    "dim_customers": build_dim_customers,
    "dim_products": build_dim_products,
    "dim_sellers": build_dim_sellers,
    "dim_dates": build_dim_dates,
    "fact_orders": build_fact_orders,
    "fact_order_items": build_fact_order_items,
    "fact_payments": build_fact_payments,
    "fact_reviews": build_fact_reviews
}


def run_marts_pipeline(
    spark: SparkSession,
    build_order: List[str]
) -> List[Dict[str, Any]]:
    """
    Run all mart builders in the configured order.
    """

    results = []

    for mart_name in build_order:
        print("=" * 100)
        print(f"Building mart: {mart_name}")
        print("=" * 100)

        builder = MART_BUILDERS.get(mart_name)

        if builder is None:
            raise ValueError(f"No mart builder found for: {mart_name}")

        try:
            result = builder(spark)
            results.append(result)

        except Exception as error:
            error_message = str(error)

            print(f"FAILED: {mart_name}")
            print(error_message)

            results.append({
                "mart_name": f"marts.{mart_name}",
                "status": "FAILED",
                "rows_read": 0,
                "rows_inserted": 0,
                "error_message": error_message
            })

    return results