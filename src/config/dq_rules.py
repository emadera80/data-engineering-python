"""
Data quality rules for the Olist PySpark ETL project.

Supported rule types:
- row_count_min
- not_null
- unique_key
- accepted_values
- value_range
- non_negative
- foreign_key
- expression
"""

DQ_RULES = [
    # ============================================================
    # STAGING TABLE ROW COUNT CHECKS
    # ============================================================
    {
        "rule_name": "staging customers has rows",
        "rule_type": "row_count_min",
        "table_name": "staging.olist_customers",
        "min_count": 1,
        "severity": "ERROR"
    },
    {
        "rule_name": "staging orders has rows",
        "rule_type": "row_count_min",
        "table_name": "staging.olist_orders",
        "min_count": 1,
        "severity": "ERROR"
    },
    {
        "rule_name": "staging order items has rows",
        "rule_type": "row_count_min",
        "table_name": "staging.olist_order_items",
        "min_count": 1,
        "severity": "ERROR"
    },

    # ============================================================
    # REQUIRED KEY CHECKS
    # ============================================================
    {
        "rule_name": "customer_id is not null",
        "rule_type": "not_null",
        "table_name": "staging.olist_customers",
        "column_name": "customer_id",
        "severity": "ERROR"
    },
    {
        "rule_name": "order_id is not null",
        "rule_type": "not_null",
        "table_name": "staging.olist_orders",
        "column_name": "order_id",
        "severity": "ERROR"
    },
    {
        "rule_name": "product_id is not null",
        "rule_type": "not_null",
        "table_name": "staging.olist_products",
        "column_name": "product_id",
        "severity": "ERROR"
    },
    {
        "rule_name": "seller_id is not null",
        "rule_type": "not_null",
        "table_name": "staging.olist_sellers",
        "column_name": "seller_id",
        "severity": "ERROR"
    },

    # ============================================================
    # UNIQUE KEY CHECKS
    # ============================================================
    {
        "rule_name": "customer_id is unique",
        "rule_type": "unique_key",
        "table_name": "staging.olist_customers",
        "columns": ["customer_id"],
        "severity": "ERROR"
    },
    {
        "rule_name": "order_id is unique",
        "rule_type": "unique_key",
        "table_name": "staging.olist_orders",
        "columns": ["order_id"],
        "severity": "ERROR"
    },
    {
        "rule_name": "product_id is unique",
        "rule_type": "unique_key",
        "table_name": "staging.olist_products",
        "columns": ["product_id"],
        "severity": "ERROR"
    },
    {
        "rule_name": "seller_id is unique",
        "rule_type": "unique_key",
        "table_name": "staging.olist_sellers",
        "columns": ["seller_id"],
        "severity": "ERROR"
    },
    {
        "rule_name": "order item key is unique",
        "rule_type": "unique_key",
        "table_name": "staging.olist_order_items",
        "columns": ["order_id", "order_item_id"],
        "severity": "ERROR"
    },
    {
        "rule_name": "payment key is unique",
        "rule_type": "unique_key",
        "table_name": "staging.olist_order_payments",
        "columns": ["order_id", "payment_sequential"],
        "severity": "ERROR"
    },

    # ============================================================
    # ACCEPTED VALUE CHECKS
    # ============================================================
    {
        "rule_name": "order_status has valid values",
        "rule_type": "accepted_values",
        "table_name": "staging.olist_orders",
        "column_name": "order_status",
        "accepted_values": [
            "delivered",
            "shipped",
            "canceled",
            "unavailable",
            "invoiced",
            "processing",
            "created",
            "approved"
        ],
        "severity": "ERROR"
    },
    {
        "rule_name": "review_score is between 1 and 5",
        "rule_type": "value_range",
        "table_name": "staging.olist_order_reviews",
        "column_name": "review_score",
        "min_value": 1,
        "max_value": 5,
        "severity": "ERROR"
    },

    # ============================================================
    # NON-NEGATIVE NUMERIC CHECKS
    # ============================================================
    {
        "rule_name": "order item price is non-negative",
        "rule_type": "non_negative",
        "table_name": "staging.olist_order_items",
        "column_name": "price",
        "severity": "ERROR"
    },
    {
        "rule_name": "freight value is non-negative",
        "rule_type": "non_negative",
        "table_name": "staging.olist_order_items",
        "column_name": "freight_value",
        "severity": "ERROR"
    },
    {
        "rule_name": "payment value is non-negative",
        "rule_type": "non_negative",
        "table_name": "staging.olist_order_payments",
        "column_name": "payment_value",
        "severity": "ERROR"
    },

    # ============================================================
    # FOREIGN KEY CHECKS
    # ============================================================
    {
        "rule_name": "orders customer_id exists in customers",
        "rule_type": "foreign_key",
        "child_table": "staging.olist_orders",
        "child_columns": ["customer_id"],
        "parent_table": "staging.olist_customers",
        "parent_columns": ["customer_id"],
        "severity": "ERROR"
    },
    {
        "rule_name": "order_items order_id exists in orders",
        "rule_type": "foreign_key",
        "child_table": "staging.olist_order_items",
        "child_columns": ["order_id"],
        "parent_table": "staging.olist_orders",
        "parent_columns": ["order_id"],
        "severity": "ERROR"
    },
    {
        "rule_name": "order_items product_id exists in products",
        "rule_type": "foreign_key",
        "child_table": "staging.olist_order_items",
        "child_columns": ["product_id"],
        "parent_table": "staging.olist_products",
        "parent_columns": ["product_id"],
        "severity": "ERROR"
    },
    {
        "rule_name": "order_items seller_id exists in sellers",
        "rule_type": "foreign_key",
        "child_table": "staging.olist_order_items",
        "child_columns": ["seller_id"],
        "parent_table": "staging.olist_sellers",
        "parent_columns": ["seller_id"],
        "severity": "ERROR"
    },
    {
        "rule_name": "payments order_id exists in orders",
        "rule_type": "foreign_key",
        "child_table": "staging.olist_order_payments",
        "child_columns": ["order_id"],
        "parent_table": "staging.olist_orders",
        "parent_columns": ["order_id"],
        "severity": "ERROR"
    },
    {
        "rule_name": "reviews order_id exists in orders",
        "rule_type": "foreign_key",
        "child_table": "staging.olist_order_reviews",
        "child_columns": ["order_id"],
        "parent_table": "staging.olist_orders",
        "parent_columns": ["order_id"],
        "severity": "ERROR"
    },

    # ============================================================
    # MARTS ROW COUNT CHECKS
    # ============================================================
    {
        "rule_name": "dim_customers has rows",
        "rule_type": "row_count_min",
        "table_name": "marts.dim_customers",
        "min_count": 1,
        "severity": "ERROR"
    },
    {
        "rule_name": "dim_products has rows",
        "rule_type": "row_count_min",
        "table_name": "marts.dim_products",
        "min_count": 1,
        "severity": "ERROR"
    },
    {
        "rule_name": "fact_orders has rows",
        "rule_type": "row_count_min",
        "table_name": "marts.fact_orders",
        "min_count": 1,
        "severity": "ERROR"
    },
    {
        "rule_name": "fact_order_items has rows",
        "rule_type": "row_count_min",
        "table_name": "marts.fact_order_items",
        "min_count": 1,
        "severity": "ERROR"
    },

    # ============================================================
    # BUSINESS LOGIC CHECKS
    # ============================================================
    {
        "rule_name": "delivered orders should not have negative delivery days",
        "rule_type": "expression",
        "table_name": "marts.fact_orders",
        "condition": "delivery_days IS NULL OR delivery_days >= 0",
        "severity": "ERROR"
    },
    {
        "rule_name": "fact order item total value is non-negative",
        "rule_type": "non_negative",
        "table_name": "marts.fact_order_items",
        "column_name": "item_total_value",
        "severity": "ERROR"
    },
    {
        "rule_name": "review response days is non-negative",
        "rule_type": "expression",
        "table_name": "marts.fact_reviews",
        "condition": "review_response_days IS NULL OR review_response_days >= 0",
        "severity": "WARN"
    }
]