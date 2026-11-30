# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer - Data Cleansing and Validation
# MAGIC 
# MAGIC This notebook processes data through the Silver layer with data quality validations.
# MAGIC 
# MAGIC ## Features:
# MAGIC - Data cleansing transformations
# MAGIC - Data quality rule validation
# MAGIC - Quarantine failed records
# MAGIC - Merge into target tables

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

import sys
sys.path.append('/Workspace/databricks-etl-framework/src')

from silver.silver_layer import SilverTransformation
from utils.config_reader import ConfigReader
from utils.logger import get_logger

logger = get_logger("silver_processing", "INFO")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.dropdown("table_name", "customers", ["customers", "orders", "products"], "Table Name")

CONFIG_PATH = "/Workspace/databricks-etl-framework/config"
table_name = dbutils.widgets.get("table_name")

logger.info(f"Processing table: {table_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Silver Layer

# COMMAND ----------

config_reader = ConfigReader(CONFIG_PATH)
table_config = config_reader.get_table_config(table_name)

if not table_config:
    raise ValueError(f"Table configuration not found for: {table_name}")

silver = SilverTransformation(spark, config_reader)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execute Silver Transformation

# COMMAND ----------

result = silver.execute(table_config)

print("=" * 80)
print("SILVER LAYER EXECUTION RESULTS")
print("=" * 80)
print(f"Status: {result['status']}")
print(f"Table: {result['table']}")
print(f"Row Count: {result.get('row_count', 'N/A')}")
print(f"Duration: {result.get('duration_seconds', 0):.2f} seconds")

if result['status'] == 'failed':
    print(f"Error: {result.get('error')}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Silver Data

# COMMAND ----------

silver_table = table_config['silver_table']
silver_df = spark.table(silver_table)

print(f"\nSilver Table: {silver_table}")
print(f"Total Records: {silver_df.count()}")

# Data quality summary
print("\nData Quality Status:")
dq_summary = silver_df.groupBy("dq_status").count()
display(dq_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC ## View Sample Data

# COMMAND ----------

print("Sample Valid Records:")
display(silver_df.filter("dq_status = 'passed'").limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Failed Records (Quarantine)

# COMMAND ----------

failed_records = silver_df.filter("dq_status = 'failed'")
failed_count = failed_records.count()

print(f"Failed Records: {failed_count}")

if failed_count > 0:
    print("\nSample Failed Records:")
    display(failed_records.limit(10))
    
    # Show DQ flag columns
    dq_flag_cols = [c for c in failed_records.columns if c.startswith("dq_flag_")]
    if dq_flag_cols:
        print("\nDQ Validation Flags:")
        display(failed_records.select(*dq_flag_cols).limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## View DQ Metrics

# COMMAND ----------

try:
    dq_metrics = spark.sql(f"""
        SELECT *
        FROM audit.dq_metrics
        WHERE table_name = '{table_name}'
        ORDER BY execution_timestamp DESC
        LIMIT 10
    """)
    
    print("Recent DQ Metrics:")
    display(dq_metrics)
    
except Exception as e:
    logger.warning(f"Could not retrieve DQ metrics: {str(e)}")
