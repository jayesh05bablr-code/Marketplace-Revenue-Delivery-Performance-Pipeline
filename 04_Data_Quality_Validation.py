# Databricks notebook source

from pyspark.sql import functions as F

CATALOG = "marketplace_catalog"
SCHEMA = "team6_marketplace"

def table(name):
    return spark.table(f"{CATALOG}.{SCHEMA}.{name}")

print("Data quality validation started.")


# COMMAND ----------


tables_to_check = [
    "silver_customers",
    "silver_sellers",
    "silver_products",
    "silver_orders",
    "silver_order_items",
    "dim_customer",
    "dim_seller",
    "dim_product",
    "dim_date",
    "fact_order_items"
]

for name in tables_to_check:
    df = table(name)
    print(name, ":", df.count(), "rows")


# COMMAND ----------


key_checks = {
    "silver_customers": ["customer_id"],
    "silver_sellers": ["seller_id"],
    "silver_products": ["product_id"],
    "silver_orders": ["order_id"],
    "silver_order_items": ["order_id", "order_item_id"],
    "dim_customer": ["customer_id"],
    "dim_seller": ["seller_id"],
    "dim_product": ["product_id"],
    "dim_date": ["date_key"],
    "fact_order_items": ["order_id", "order_item_id"]
}

for name, keys in key_checks.items():
    df = table(name)

    duplicate_count = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print(name, "| Duplicate keys:", duplicate_count)


# COMMAND ----------


tables_for_null_check = [
    "silver_customers",
    "silver_orders",
    "silver_order_items",
    "silver_products",
    "silver_sellers",
    "fact_order_items"
]

for name in tables_for_null_check:
    df = table(name)

    print("\nTable:", name)

    null_counts = df.select([
        F.count(
            F.when(F.col(c).isNull(), c)
        ).alias(c)
        for c in df.columns
    ])

    display(null_counts)


# COMMAND ----------


fact = table("fact_order_items")

orphan_checks = [
    ("customer_id", "dim_customer", "customer_id"),
    ("seller_id", "dim_seller", "seller_id"),
    ("product_id", "dim_product", "product_id"),
    ("date_key", "dim_date", "date_key")
]

for fact_key, dimension, dimension_key in orphan_checks:

    dimension_df = table(dimension)

    orphan_count = (
        fact.select(fact_key).distinct()
        .join(
            dimension_df.select(dimension_key).distinct(),
            fact[fact_key] == dimension_df[dimension_key],
            "left_anti"
        )
        .count()
    )

    print(fact_key, "| Orphan records:", orphan_count)


# COMMAND ----------


orders = table("silver_orders")

invalid_delivery_dates = (
    orders.filter(
        F.col("order_delivered_customer_date").isNotNull() &
        F.col("order_purchase_timestamp").isNotNull() &
        (
            F.col("order_delivered_customer_date") <
            F.col("order_purchase_timestamp")
        )
    )
)

print(
    "Invalid delivery date records:",
    invalid_delivery_dates.count()
)

display(invalid_delivery_dates)


# COMMAND ----------


quality_results = []

for name, keys in key_checks.items():

    df = table(name)

    row_count = df.count()

    duplicate_count = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    null_key_condition = None

    for key in keys:
        condition = F.col(key).isNull()
        null_key_condition = (
            condition if null_key_condition is None
            else null_key_condition | condition
        )

    null_key_count = df.filter(null_key_condition).count()

    quality_results.append((
        name,
        row_count,
        duplicate_count,
        null_key_count
    ))

quality_log = spark.createDataFrame(
    quality_results,
    [
        "table_name",
        "row_count",
        "duplicate_key_count",
        "null_key_count"
    ]
).withColumn(
    "validation_timestamp",
    F.current_timestamp()
)

quality_log.write.format("delta").mode("overwrite").saveAsTable(
    f"{CATALOG}.{SCHEMA}.data_quality_log"
)

display(quality_log)
