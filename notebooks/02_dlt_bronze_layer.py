# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Layer Pipeline
# MAGIC 
# MAGIC This notebook defines Bronze layer materialized views using Spark Declarative Pipelines.
# MAGIC 
# MAGIC ## Bronze Layer Features:
# MAGIC - Raw data ingestion from multiple sources (Delta, CSV, JSON, Parquet)
# MAGIC - Schema enforcement and type casting
# MAGIC - Metadata enrichment (timestamps, source info)
# MAGIC - Automatic partitioning

# COMMAND ----------

import sys
from pyspark import pipelines as dp
from pyspark.sql import functions as F

sys.path.append('/Workspace/databricks-etl-framework/src')

from utils.config_reader import ConfigReader
from bronze.bronze_layer import BronzeTransformation

CONFIG_PATH = "/Workspace/databricks-etl-framework/config"
config_reader = ConfigReader(CONFIG_PATH)
bronze_layer = BronzeTransformation(spark, config_reader)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Table Definitions

# COMMAND ----------

# Example: Define Bronze table for Customers
@dp.materialized_view(
    name="bronze_customers",
    comment="Bronze layer - Raw customer data",
    partition_cols=["ingestion_date"],
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true"
    }
)
def bronze_customers():
    """Ingest raw customer data"""
    table_config = config_reader.get_table_config("customers")
    return bronze_layer.transform(table_config)

# COMMAND ----------

# Example: Define Bronze table for Orders
@dp.materialized_view(
    name="bronze_orders",
    comment="Bronze layer - Raw orders data",
    partition_cols=["order_date"],
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true"
    }
)
def bronze_orders():
    """Ingest raw orders data"""
    table_config = config_reader.get_table_config("orders")
    return bronze_layer.transform(table_config)

# COMMAND ----------

# Example: Define Bronze table for Products
@dp.materialized_view(
    name="bronze_products",
    comment="Bronze layer - Raw product catalog",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true"
    }
)
def bronze_products():
    """Ingest raw product data"""
    table_config = config_reader.get_table_config("products")
    return bronze_layer.transform(table_config)

# COMMAND ----------

# Example: Define Bronze table for Transactions (CSV source)
@dp.materialized_view(
    name="bronze_transactions",
    comment="Bronze layer - Raw transaction data from CSV files",
    partition_cols=["transaction_date"],
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true"
    }
)
def bronze_transactions():
    """Ingest raw transaction data from CSV"""
    table_config = config_reader.get_table_config("transactions")
    return bronze_layer.transform(table_config)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Additional Bronze Tables
# MAGIC 
# MAGIC Add more bronze table definitions here following the same pattern.
# MAGIC Each table automatically includes:
# MAGIC - Ingestion timestamp
# MAGIC - Source file tracking
# MAGIC - ETL metadata columns
