# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer Pipeline
# MAGIC 
# MAGIC This notebook defines Gold layer materialized views and a temporary view using Spark Declarative Pipelines.
# MAGIC 
# MAGIC ## Gold Layer Features:
# MAGIC - Multi-table joins
# MAGIC - Business aggregations
# MAGIC - Calculated metrics
# MAGIC - Analytics-ready datasets
# MAGIC - Materialized views for performance

# COMMAND ----------

import sys
from pyspark import pipelines as dp
from pyspark.sql import functions as F

sys.path.append('/Workspace/databricks-etl-framework/src')

from utils.config_reader import ConfigReader
from gold.gold_layer import GoldTransformation

CONFIG_PATH = "/Workspace/databricks-etl-framework/config"
config_reader = ConfigReader(CONFIG_PATH)
gold_layer = GoldTransformation(spark, config_reader)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Table Definitions

# COMMAND ----------

# Example: Customer Summary with aggregated metrics
@dp.materialized_view(
    name="gold_customer_summary",
    comment="Gold layer - Customer summary with aggregated metrics",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true"
    }
)
def gold_customer_summary():
    """Customer summary with total orders and revenue"""
    customers = spark.read.table("silver_customers")
    orders = spark.read.table("silver_orders")
    
    return (
        customers
        .join(orders, "customer_id", "left")
        .groupBy(
            "customer_id", 
            "first_name", 
            "last_name", 
            "email", 
            "city", 
            "state"
        )
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("total_amount").alias("total_revenue"),
            F.avg("total_amount").alias("avg_order_value"),
            F.max("order_date").alias("last_order_date"),
            F.min("order_date").alias("first_order_date")
        )
        .withColumn("etl_insert_timestamp", F.current_timestamp())
        .withColumn("etl_layer", F.lit("gold"))
    )

# COMMAND ----------

# Example: Daily Sales Summary
@dp.materialized_view(
    name="gold_daily_sales",
    comment="Gold layer - Daily sales aggregated metrics",
    partition_cols=["order_date"],
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true"
    }
)
def gold_daily_sales():
    """Daily sales summary with metrics"""
    orders = spark.read.table("silver_orders")
    
    return (
        orders
        .filter("order_status != 'cancelled'")
        .groupBy(F.to_date("order_date").alias("order_date"))
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("total_amount").alias("total_revenue"),
            F.avg("total_amount").alias("avg_order_value"),
            F.countDistinct("customer_id").alias("unique_customers")
        )
        .withColumn("etl_insert_timestamp", F.current_timestamp())
        .withColumn("etl_layer", F.lit("gold"))
    )

# COMMAND ----------

# Example: Product Performance
@dp.materialized_view(
    name="gold_product_performance",
    comment="Gold layer - Product sales performance metrics",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true"
    }
)
def gold_product_performance():
    """Product performance with sales metrics"""
    products = spark.read.table("silver_products")
    transactions = spark.read.table("silver_transactions")
    
    return (
        products
        .join(transactions, "product_id", "left")
        .groupBy(
            "product_id",
            "product_name",
            "category",
            "subcategory",
            "price",
            "cost"
        )
        .agg(
            F.sum("quantity").alias("total_quantity_sold"),
            F.sum("total_amount").alias("total_revenue"),
            F.count("transaction_id").alias("total_transactions"),
            F.max("transaction_date").alias("last_sale_date")
        )
        .withColumn("profit_margin", (F.col("price") - F.col("cost")) / F.col("price") * 100)
        .withColumn("etl_insert_timestamp", F.current_timestamp())
        .withColumn("etl_layer", F.lit("gold"))
    )

# COMMAND ----------

# Example: Customer Orders (enriched view)
@dp.temporary_view(
    name="gold_customer_orders_view",
    comment="Gold view - Enriched customer orders for analytics"
)
def gold_customer_orders_view():
    """Enriched view of customer orders with customer details"""
    customers = spark.read.table("silver_customers")
    orders = spark.read.table("silver_orders")
    
    return (
        orders
        .join(
            customers.select(
                "customer_id",
                "first_name",
                "last_name",
                "email",
                "city",
                "state"
            ),
            "customer_id",
            "inner"
        )
        .withColumn("customer_name", F.concat_ws(" ", F.col("first_name"), F.col("last_name")))
        .withColumn("order_year", F.year("order_date"))
        .withColumn("order_month", F.month("order_date"))
        .withColumn("order_quarter", F.quarter("order_date"))
    )

# COMMAND ----------

# Example: Monthly Revenue Trend
@dp.materialized_view(
    name="gold_monthly_revenue",
    comment="Gold layer - Monthly revenue trends",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true"
    }
)
def gold_monthly_revenue():
    """Monthly revenue aggregation"""
    orders = spark.read.table("silver_orders")
    
    return (
        orders
        .filter("order_status != 'cancelled'")
        .withColumn("year", F.year("order_date"))
        .withColumn("month", F.month("order_date"))
        .groupBy("year", "month")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("total_amount").alias("total_revenue"),
            F.avg("total_amount").alias("avg_order_value"),
            F.countDistinct("customer_id").alias("unique_customers")
        )
        .withColumn("etl_insert_timestamp", F.current_timestamp())
        .withColumn("etl_layer", F.lit("gold"))
        .orderBy("year", "month")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Additional Gold Tables
# MAGIC 
# MAGIC Add more gold aggregations and business views here.
# MAGIC Consider using:
# MAGIC - `@dp.materialized_view()` for batch materialized datasets
# MAGIC - `@dp.table()` for streaming tables
# MAGIC - `@dp.temporary_view()` for pipeline-local views (computed on-demand)
