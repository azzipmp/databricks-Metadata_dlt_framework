# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer - Business Analytics
# MAGIC 
# MAGIC This notebook processes data through the Gold layer with business-level aggregations.
# MAGIC 
# MAGIC ## Features:
# MAGIC - Multi-table joins
# MAGIC - Aggregations and metrics
# MAGIC - Business logic transformations
# MAGIC - Table optimization

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

import sys
sys.path.append('/Workspace/databricks-etl-framework/src')

from gold.gold_layer import GoldTransformation
from utils.config_reader import ConfigReader
from utils.logger import get_logger

logger = get_logger("gold_processing", "INFO")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.dropdown(
    "transformation_name", 
    "customer_summary", 
    ["customer_summary", "daily_sales", "product_catalog"], 
    "Transformation"
)

CONFIG_PATH = "/Workspace/databricks-etl-framework/config"
transformation_name = dbutils.widgets.get("transformation_name")

logger.info(f"Running transformation: {transformation_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Gold Layer

# COMMAND ----------

config_reader = ConfigReader(CONFIG_PATH)
gold_transformations = config_reader.get_gold_transformations()

# Find the specified transformation
transformation_config = None
for config in gold_transformations:
    if config['name'] == transformation_name:
        transformation_config = config
        break

if not transformation_config:
    raise ValueError(f"Transformation not found: {transformation_name}")

gold = GoldTransformation(spark, config_reader)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execute Gold Transformation

# COMMAND ----------

result = gold.execute_gold_transformation(transformation_config)

print("=" * 80)
print("GOLD LAYER EXECUTION RESULTS")
print("=" * 80)
print(f"Status: {result['status']}")
print(f"Transformation: {result.get('transformation', 'N/A')}")
print(f"Target Table: {result.get('target_table', 'N/A')}")
print(f"Row Count: {result.get('row_count', 'N/A')}")
print(f"Duration: {result.get('duration_seconds', 0):.2f} seconds")

if result['status'] == 'failed':
    print(f"Error: {result.get('error')}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Gold Data

# COMMAND ----------

gold_table = transformation_config['target_table']
gold_df = spark.table(gold_table)

print(f"\nGold Table: {gold_table}")
print(f"Record Count: {gold_df.count()}")
print("\nSchema:")
gold_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## View Sample Results

# COMMAND ----------

print(f"\nSample data from {gold_table}:")
display(gold_df.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Analyze Results

# COMMAND ----------

# Show statistics based on transformation type
if transformation_name == "customer_summary":
    print("Customer Summary Statistics:")
    display(gold_df.select(
        "customer_id", 
        "first_name", 
        "last_name", 
        "total_orders", 
        "total_spent", 
        "avg_order_value"
    ).orderBy("total_spent", ascending=False).limit(20))
    
elif transformation_name == "daily_sales":
    print("Daily Sales Trends:")
    display(gold_df.select(
        "order_date",
        "order_count",
        "daily_revenue",
        "avg_order_value",
        "unique_customers"
    ).orderBy("order_date", ascending=False).limit(30))
    
elif transformation_name == "product_catalog":
    print("Product Catalog with Pricing:")
    display(gold_df.select(
        "product_id",
        "product_name",
        "category",
        "price",
        "profit_margin",
        "price_category"
    ).limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Visualizations

# COMMAND ----------

# Example visualizations based on transformation
if transformation_name == "daily_sales":
    # This will show a chart in Databricks
    display(gold_df.select("order_date", "daily_revenue", "order_count").orderBy("order_date"))
    
elif transformation_name == "customer_summary":
    display(gold_df.select("state", "total_orders").groupBy("state").sum("total_orders").orderBy("sum(total_orders)", ascending=False))
