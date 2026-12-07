# Databricks notebook source

from pyspark.sql import functions as F

CATALOG = "marketplace_catalog"
SCHEMA = "team6_marketplace"

def silver(name):
    return spark.table(f"{CATALOG}.{SCHEMA}.silver_{name}")

def save_delta(df, table_name):
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{CATALOG}.{SCHEMA}.{table_name}")
    )

print("Data modeling configuration completed.")


# COMMAND ----------


customers = silver("customers")

dim_customer = (
    customers
    .select(
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    )
    .dropDuplicates(["customer_id"])
)

save_delta(dim_customer, "dim_customer")

print("dim_customer created:", dim_customer.count())


# COMMAND ----------


sellers = silver("sellers")

dim_seller = (
    sellers
    .select(
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state"
    )
    .dropDuplicates(["seller_id"])
)

save_delta(dim_seller, "dim_seller")

print("dim_seller created:", dim_seller.count())


# COMMAND ----------


products = silver("products")

dim_product = (
    products
    .dropDuplicates(["product_id"])
)

save_delta(dim_product, "dim_product")

print("dim_product created:", dim_product.count())


# COMMAND ----------


orders = silver("orders")

date_source = (
    orders
    .select(
        F.to_date("order_purchase_timestamp").alias("full_date")
    )
    .filter(F.col("full_date").isNotNull())
    .distinct()
)

dim_date = (
    date_source
    .withColumn(
        "date_key",
        F.date_format("full_date", "yyyyMMdd").cast("int")
    )
    .withColumn("year", F.year("full_date"))
    .withColumn("quarter", F.quarter("full_date"))
    .withColumn("month", F.month("full_date"))
    .withColumn("month_name", F.date_format("full_date", "MMMM"))
    .withColumn("day", F.dayofmonth("full_date"))
    .withColumn("day_of_week", F.date_format("full_date", "EEEE"))
)

save_delta(dim_date, "dim_date")

print("dim_date created:", dim_date.count())


# COMMAND ----------


items = silver("order_items")
orders = silver("orders")
reviews = silver("reviews")

# Aggregate review scores at order level
review_by_order = (
    reviews
    .groupBy("order_id")
    .agg(
        F.avg(
            F.col("review_score").cast("double")
        ).alias("review_score")
    )
)

# Select required order columns
order_details = orders.select(
    "order_id",
    "customer_id",
    "order_purchase_timestamp",
    "order_status",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
)

# Build the fact table
fact_order_items = (
    items
    .join(order_details, on="order_id", how="left")
    .join(review_by_order, on="order_id", how="left")
    .withColumn(
        "date_key",
        F.date_format(
            "order_purchase_timestamp", "yyyyMMdd"
        ).cast("int")
    )
    .select(
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "customer_id",
        "date_key",
        "price",
        "freight_value",
        "order_status",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "review_score"
    )
)

save_delta(fact_order_items, "fact_order_items")

print("Fact table created:", fact_order_items.count())


# COMMAND ----------


model_tables = [
    "dim_customer",
    "dim_seller",
    "dim_product",
    "dim_date",
    "fact_order_items"
]

for table in model_tables:
    df = spark.table(f"{CATALOG}.{SCHEMA}.{table}")
    print(
        table,
        "| Rows:", df.count(),
        "| Columns:", len(df.columns)
    )

print("Expected order-item rows:", items.count())
print("Actual fact-table rows:", fact_order_items.count())


# COMMAND ----------

display(
    spark.table(
        "marketplace_catalog.team6_marketplace.fact_order_items"
    )
)