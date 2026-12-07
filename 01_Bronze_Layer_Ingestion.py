# Databricks notebook source

from pyspark.sql import functions as F

# Project configuration
CATALOG = "marketplace_catalog"
SCHEMA = "team6_marketplace"

VOLUME_PATH = "/Volumes/marketplace_catalog/team6_marketplace/olist_raw_data"

# Create schema if it does not exist
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# Mapping of CSV files
FILES = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv"
}

print("Project configuration completed.")


# COMMAND ----------


for name, filename in FILES.items():

    file_path = f"{VOLUME_PATH}/{filename}"

    # Read raw CSV without inferring data types
    df = (
        spark.read
        .format("csv")
        .option("header", True)
        .option("inferSchema", False)
        .load(file_path)
    )

    # Add metadata columns
    df = (
        df.withColumn("load_timestamp", F.current_timestamp())
          .withColumn("source_file_name", F.lit(filename))
    )

    # Write as Bronze Delta table
    table_name = f"{CATALOG}.{SCHEMA}.bronze_{name}"

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )

    print(f"Successfully created: {table_name}")


# COMMAND ----------


for name in FILES.keys():

    table_name = f"{CATALOG}.{SCHEMA}.bronze_{name}"

    df = spark.table(table_name)

    print(
        table_name,
        "| Rows:", df.count(),
        "| Columns:", len(df.columns)
    )


# COMMAND ----------

display(
    spark.table(
        "marketplace_catalog.team6_marketplace.bronze_orders"
    )
)