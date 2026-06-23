"""
Configuration for marts layer build order.

The order matters:
1. Dimensions first
2. Facts second
"""

MART_BUILD_ORDER = [
    "dim_customers",
    "dim_products",
    "dim_sellers",
    "dim_dates",
    "fact_orders",
    "fact_order_items",
    "fact_payments",
    "fact_reviews"
]