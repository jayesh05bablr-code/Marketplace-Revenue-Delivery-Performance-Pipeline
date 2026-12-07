# Databricks notebook source

from pyspark.sql import functions as F

CATALOG = "marketplace_catalog"
SCHEMA = "team6_marketplace"

def read_table(name):
    return spark.table(f"{CATALOG}.{SCHEMA}.{name}")

def save_gold(df, name):
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{CATALOG}.{SCHEMA}.{name}")
    )

print("Gold layer configuration completed.")


# COMMAND ----------

# DBTITLE 1,Cell 2

fact = read_table("fact_order_items")
products = read_table("dim_product")
orders = read_table("silver_orders")
translations = read_table("bronze_category_translation")

# dim_product only has the Portuguese category name; the English name
# comes from the category translation table.
product_categories = (
    products
    .select("product_id", "product_category_name")
    .join(
        translations.select("product_category_name",
                            "product_category_name_english"),
        "product_category_name", "left"
    )
    .select("product_id", "product_category_name_english")
)

monthly_category_revenue = (
    fact
    .join(product_categories, "product_id", "left")
    .join(
        orders.select("order_id", "order_purchase_timestamp"),
        "order_id", "left"
    )
    .withColumn(
        "year_month",
        F.date_format("order_purchase_timestamp", "yyyy-MM")
    )
    .groupBy("year_month", "product_category_name_english")
    .agg(
        F.sum("price").alias("total_revenue"),
        F.sum("freight_value").alias("total_freight"),
        F.countDistinct("order_id").alias("total_orders")
    )
    .orderBy("year_month", F.desc("total_revenue"))
)

save_gold(monthly_category_revenue, "gold_monthly_category_revenue")

display(monthly_category_revenue)


# COMMAND ----------


customers = read_table("dim_customer")

revenue_by_state = (
    fact
    .join(customers.select("customer_id", "customer_state"),
          "customer_id", "left")
    .groupBy("customer_state")
    .agg(
        F.sum("price").alias("total_revenue"),
        F.countDistinct("order_id").alias("total_orders"),
        F.count("*").alias("total_order_items")
    )
    .orderBy(F.desc("total_revenue"))
)

save_gold(revenue_by_state, "gold_revenue_by_state")

display(revenue_by_state)


# COMMAND ----------


orders = read_table("silver_orders")
customers = read_table("dim_customer")

delivery_by_state = (
    orders
    .join(
        customers.select("customer_id", "customer_state"),
        "customer_id",
        "left"
    )
    .filter(F.col("order_delivered_customer_date").isNotNull())
    .withColumn(
        "delivery_delay_days",
        F.datediff(
            "order_delivered_customer_date",
            "order_estimated_delivery_date"
        )
    )
    .groupBy("customer_state")
    .agg(
        F.count("order_id").alias("delivered_orders"),
        F.round(F.avg("delivery_delay_days"), 2).alias("avg_delay_days"),
        F.sum(
            F.when(F.col("delivery_delay_days") > 0, 1).otherwise(0)
        ).alias("late_orders")
    )
    .orderBy(F.desc("avg_delay_days"))
)

save_gold(delivery_by_state, "gold_delivery_by_state")

display(delivery_by_state)


# COMMAND ----------

# DBTITLE 1,Cell 5

sellers = read_table("dim_seller")
orders = read_table("silver_orders")

seller_scorecard = (
    fact
    .join(
        sellers.select("seller_id", "seller_city", "seller_state"),
        "seller_id", "left"
    )
    .join(
        orders.select(
            "order_id",
            "order_delivered_customer_date",
            "order_estimated_delivery_date"
        ).alias("o"),
        "order_id", "left"
    )
    .withColumn(
        "delivery_delay_days",
        F.datediff(
            F.col("o.order_delivered_customer_date"),
            F.col("o.order_estimated_delivery_date")
        )
    )
    .groupBy("seller_id", "seller_city", "seller_state")
    .agg(
        F.round(F.sum("price"), 2).alias("seller_revenue"),
        F.countDistinct("order_id").alias("total_orders"),
        F.round(F.avg("review_score"), 2).alias("avg_review_score"),
        F.round(F.avg("delivery_delay_days"), 2).alias("avg_delivery_delay")
    )
    .orderBy(F.desc("seller_revenue"))
)

save_gold(seller_scorecard, "gold_seller_scorecard")

display(seller_scorecard)


# COMMAND ----------


late_delivery_analysis = (
    fact
    .withColumn(
        "delivery_delay_days",
        F.datediff(
            "order_delivered_customer_date",
            "order_estimated_delivery_date"
        )
    )
    .filter(
        F.col("delivery_delay_days").isNotNull() &
        F.col("review_score").isNotNull()
    )
    .withColumn(
        "delivery_category",
        F.when(F.col("delivery_delay_days") > 0, "Late")
         .when(F.col("delivery_delay_days") == 0, "On Time")
         .otherwise("Early")
    )
    .groupBy("delivery_category")
    .agg(
        F.count("*").alias("order_items"),
        F.round(F.avg("review_score"), 2).alias("average_review_score")
    )
)

save_gold(late_delivery_analysis, "gold_late_delivery_review_analysis")

display(late_delivery_analysis)


# COMMAND ----------


gold_tables = [
    "gold_monthly_category_revenue",
    "gold_revenue_by_state",
    "gold_delivery_by_state",
    "gold_seller_scorecard",
    "gold_late_delivery_review_analysis"
]

for name in gold_tables:
    df = read_table(name)
    print(name, "| Rows:", df.count(), "| Columns:", len(df.columns))
