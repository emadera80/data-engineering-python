"""
Configuration for raw-to-staging transformations.

Each dataset defines:
- source_table: raw PostgreSQL table
- target_table: staging PostgreSQL table
- required_columns: columns that cannot be null
- dedupe_keys: columns used to remove duplicate records
- cast_rules: data type conversions
"""

STAGING_TABLE_CONFIGS = {
    "customers": {
        "source_table": "raw.olist_customers",
        "target_table": "staging.olist_customers",
        "required_columns": ["customer_id", "customer_unique_id"],
        "dedupe_keys": ["customer_id"],
        "cast_rules": {
            "customer_zip_code_prefix": "integer"
        }
    },

    "orders": {
        "source_table": "raw.olist_orders",
        "target_table": "staging.olist_orders",
        "required_columns": ["order_id", "customer_id"],
        "dedupe_keys": ["order_id"],
        "cast_rules": {
            "order_purchase_timestamp": "timestamp",
            "order_approved_at": "timestamp",
            "order_delivered_carrier_date": "timestamp",
            "order_delivered_customer_date": "timestamp",
            "order_estimated_delivery_date": "timestamp"
        }
    },

    "order_items": {
        "source_table": "raw.olist_order_items",
        "target_table": "staging.olist_order_items",
        "required_columns": ["order_id", "order_item_id", "product_id", "seller_id"],
        "dedupe_keys": ["order_id", "order_item_id"],
        "cast_rules": {
            "order_item_id": "integer",
            "shipping_limit_date": "timestamp",
            "price": "decimal(12,2)",
            "freight_value": "decimal(12,2)"
        }
    },

    "order_payments": {
        "source_table": "raw.olist_order_payments",
        "target_table": "staging.olist_order_payments",
        "required_columns": ["order_id", "payment_sequential"],
        "dedupe_keys": ["order_id", "payment_sequential"],
        "cast_rules": {
            "payment_sequential": "integer",
            "payment_installments": "integer",
            "payment_value": "decimal(12,2)"
        }
    },

    "order_reviews": {
        "source_table": "raw.olist_order_reviews",
        "target_table": "staging.olist_order_reviews",
        "required_columns": ["review_id", "order_id"],
        "dedupe_keys": ["review_id", "order_id"],
        "cast_rules": {
            "review_score": "integer",
            "review_creation_date": "timestamp",
            "review_answer_timestamp": "timestamp"
        }
    },

    "products": {
        "source_table": "raw.olist_products",
        "target_table": "staging.olist_products",
        "required_columns": ["product_id"],
        "dedupe_keys": ["product_id"],
        "cast_rules": {
            "product_name_lenght": "integer",
            "product_description_lenght": "integer",
            "product_photos_qty": "integer",
            "product_weight_g": "integer",
            "product_length_cm": "integer",
            "product_height_cm": "integer",
            "product_width_cm": "integer"
        }
    },

    "sellers": {
        "source_table": "raw.olist_sellers",
        "target_table": "staging.olist_sellers",
        "required_columns": ["seller_id"],
        "dedupe_keys": ["seller_id"],
        "cast_rules": {
            "seller_zip_code_prefix": "integer"
        }
    },

    "product_category_translation": {
        "source_table": "raw.product_category_name_translation",
        "target_table": "staging.product_category_name_translation",
        "required_columns": ["product_category_name"],
        "dedupe_keys": ["product_category_name"],
        "cast_rules": {}
    },

    "geolocation": {
        "source_table": "raw.olist_geolocation",
        "target_table": "staging.olist_geolocation",
        "required_columns": [
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng"
        ],
        "dedupe_keys": [
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state"
        ],
        "cast_rules": {
            "geolocation_zip_code_prefix": "integer",
            "geolocation_lat": "double",
            "geolocation_lng": "double"
        }
    }
}