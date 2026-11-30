# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Layer - Individual Table Processing
# MAGIC 
# MAGIC This notebook demonstrates how to process a single table through the Bronze layer.
# MAGIC 
# MAGIC ## Usage:
# MAGIC - Specify the table name to process
# MAGIC - Configure source path and format
# MAGIC - Monitor ingestion metrics

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

import sys
sys.path.append('/Workspace/databricks-etl-framework/src')

from bronze.bronze_layer import BronzeTransformation
from utils.config_reader import ConfigReader
from utils.logger import get_logger

# Note: spark, dbutils, and display are global variables provided by Databricks runtime
# They are available in all Databricks notebook cells

logger = get_logger("bronze_processing", "INFO")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

# Widget for table selection
dbutils.widgets.dropdown("table_name", "customers", ["customers", "orders", "products"], "Table Name")

CONFIG_PATH = "/Workspace/databricks-etl-framework/config"
table_name = dbutils.widgets.get("table_name")

logger.info(f"Processing table: {table_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Bronze Layer

# COMMAND ----------

# Load configuration
config_reader = ConfigReader(CONFIG_PATH)
table_config = config_reader.get_table_config(table_name)

if not table_config:
    raise ValueError(f"Table configuration not found for: {table_name}")

# Initialize bronze transformation
bronze = BronzeTransformation(spark, config_reader)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Bronze Table

# COMMAND ----------

bronze.create_bronze_table(table_config)
logger.info(f"Bronze table ready: {table_config['bronze_table']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execute Bronze Transformation

# COMMAND ----------

result = bronze.execute(table_config)

# Display results
print("=" * 80)
print("BRONZE LAYER EXECUTION RESULTS")
print("=" * 80)
print(f"Status: {result['status']}")
print(f"Table: {result['table']}")
print(f"Row Count: {result.get('row_count', 'N/A')}")
print(f"Duration: {result.get('duration_seconds', 0):.2f} seconds")

if result['status'] == 'failed':
    print(f"Error: {result.get('error')}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Bronze Data

# COMMAND ----------

bronze_table = table_config['bronze_table']
bronze_df = spark.table(bronze_table)

print(f"\nBronze Table: {bronze_table}")
print(f"Record Count: {bronze_df.count()}")
print("\nSchema:")
bronze_df.printSchema()

print("\nSample Data:")
display(bronze_df.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Quality Preview

# COMMAND ----------

# Check for metadata columns
print("Metadata Columns:")
display(bronze_df.select(
    "ingestion_timestamp",
    "ingestion_date",
    "source_system",
    "etl_insert_timestamp",
    "etl_process_date",
    "etl_layer"
).limit(5))
