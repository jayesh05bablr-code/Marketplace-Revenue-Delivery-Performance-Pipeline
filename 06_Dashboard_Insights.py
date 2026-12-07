# Databricks notebook source

from pyspark.sql import functions as F
import matplotlib.pyplot as plt

CATALOG = "marketplace_catalog"
SCHEMA = "team6_marketplace"

def gold(name):
    return spark.table(f"{CATALOG}.{SCHEMA}.{name}")

print("Dashboard analysis started.")


# COMMAND ----------


monthly = gold("gold_monthly_category_revenue")

monthly_trend = (
    monthly.groupBy("year_month")
    .agg(F.sum("total_revenue").alias("revenue"))
    .orderBy("year_month")
)

display(monthly_trend)


# COMMAND ----------


state_revenue = gold("gold_revenue_by_state").orderBy(
    F.desc("total_revenue")
)

display(state_revenue)


# COMMAND ----------


delivery = gold("gold_delivery_by_state").orderBy(
    F.desc("avg_delay_days")
)

display(delivery)


# COMMAND ----------


seller = gold("gold_seller_scorecard")

top_sellers = (
    seller.orderBy(F.desc("seller_revenue"))
    .limit(10)
)

display(top_sellers)


# COMMAND ----------


review_analysis = gold("gold_late_delivery_review_analysis")

display(review_analysis)

