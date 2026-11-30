# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer Pipeline
# MAGIC 
# MAGIC This notebook defines Silver layer materialized views using Spark Declarative Pipelines and data quality expectations.
# MAGIC 
# MAGIC ## Silver Layer Features:
# MAGIC - Data cleansing and standardization
# MAGIC - Deduplication
# MAGIC - Type casting and transformations
# MAGIC - Data quality validation with pipeline expectations
# MAGIC - Automatic quarantine of invalid records

# COMMAND ----------

import sys
from pyspark import pipelines as dp
from pyspark.sql import functions as F

sys.path.append('/Workspace/databricks-etl-framework/src')

from utils.config_reader import ConfigReader
from silver.silver_layer import SilverTransformation
from dq.dq_engine import DataQualityEngine

CONFIG_PATH = "/Workspace/databricks-etl-framework/config"
config_reader = ConfigReader(CONFIG_PATH)
silver_layer = SilverTransformation(spark, config_reader)
dq_engine = DataQualityEngine(spark, config_reader)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Table Definitions with DQ Expectations

# COMMAND ----------

# Example: Define Silver table for Customers with DQ expectations
@dp.materialized_view(
    name="silver_customers",
    comment="Silver layer - Cleansed and validated customer data",
    partition_cols=["ingestion_date"],
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true"
    }
)
@dp.expect_or_fail("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_drop("valid_email_format", "rlike(email, '^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\\\.[a-zA-Z]{2,}$')")
@dp.expect("valid_created_date", "created_date IS NOT NULL")
def silver_customers():
    """Cleansed and validated customer data"""
    table_config = config_reader.get_table_config("customers")
    return silver_layer.transform(table_config)

# COMMAND ----------

# Example: Define Silver table for Orders with DQ expectations
@dp.materialized_view(
    name="silver_orders",
    comment="Silver layer - Cleansed and validated orders",
    partition_cols=["order_date"],
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true"
    }
)
@dp.expect_or_fail("valid_order_id", "order_id IS NOT NULL")
@dp.expect_or_fail("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_drop("positive_amount", "total_amount >= 0")
@dp.expect("valid_order_status", "order_status IN ('pending', 'processing', 'shipped', 'delivered', 'cancelled', 'returned')")
def silver_orders():
    """Cleansed and validated orders data"""
    table_config = config_reader.get_table_config("orders")
    return silver_layer.transform(table_config)

# COMMAND ----------

# Example: Define Silver table for Products with DQ expectations
@dp.materialized_view(
    name="silver_products",
    comment="Silver layer - Cleansed product catalog",
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true"
    }
)
@dp.expect_or_fail("valid_product_id", "product_id IS NOT NULL")
@dp.expect_or_drop("positive_price", "price >= 0")
@dp.expect_or_fail("valid_product_name", "product_name IS NOT NULL")
def silver_products():
    """Cleansed and validated product data"""
    table_config = config_reader.get_table_config("products")
    return silver_layer.transform(table_config)

# COMMAND ----------

# Example: Define Silver table for Transactions
@dp.materialized_view(
    name="silver_transactions",
    comment="Silver layer - Cleansed transaction data",
    partition_cols=["transaction_date"],
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true"
    }
)
@dp.expect_or_fail("valid_transaction_id", "transaction_id IS NOT NULL")
@dp.expect_or_drop("positive_amount", "total_amount >= 0")
def silver_transactions():
    """Cleansed and validated transaction data"""
    table_config = config_reader.get_table_config("transactions")
    return silver_layer.transform(table_config)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quarantine Tables
# MAGIC 
# MAGIC Records that fail `expect_or_drop` expectations are automatically tracked by the pipeline.
# MAGIC Access dropped-record metrics through the Lakeflow pipeline event log:
# MAGIC ```sql
# MAGIC SELECT * FROM event_log(<pipeline_id>)
# MAGIC WHERE event_type = 'flow_progress'
# MAGIC   AND details:flow_progress:data_quality:dropped_records > 0
# MAGIC ```
