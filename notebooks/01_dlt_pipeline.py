# Databricks notebook source
# MAGIC %md
# MAGIC # Spark Declarative Pipelines ETL
# MAGIC 
# MAGIC This notebook defines a metadata-driven pipeline using the Spark Declarative Pipelines Python API.
# MAGIC 
# MAGIC ## Architecture:
# MAGIC - **Bronze Layer**: Raw data ingestion with metadata enrichment
# MAGIC - **Silver Layer**: Data cleansing, validation, and DQ expectations
# MAGIC - **Gold Layer**: Business aggregations and analytics-ready tables
# MAGIC 
# MAGIC ## Key Features:
# MAGIC - Declarative dataset definitions using @dp decorators
# MAGIC - Built-in data quality with pipeline expectations
# MAGIC - Automatic dependency management
# MAGIC - Streaming support for incremental processing
# MAGIC - Configuration-driven transformations

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup and Configuration

# COMMAND ----------

import sys
from pyspark.sql import functions as F

# Add src directory to path
sys.path.append('/Workspace/databricks-etl-framework/src')

from utils.config_reader import ConfigReader
from bronze.bronze_layer import BronzeTransformation
from silver.silver_layer import SilverTransformation
from gold.gold_layer import GoldTransformation
from utils.logger import get_logger

# Initialize configuration
CONFIG_PATH = "/Workspace/databricks-etl-framework/config"
config_reader = ConfigReader(CONFIG_PATH)
logger = get_logger("declarative_pipeline", "INFO")

# Initialize transformation layers
# Note: spark will be available in the DLT runtime
bronze_layer = BronzeTransformation(spark, config_reader)
silver_layer = SilverTransformation(spark, config_reader)
gold_layer = GoldTransformation(spark, config_reader)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer - Raw Data Ingestion
# MAGIC 
# MAGIC Dynamically create bronze tables from configuration

# COMMAND ----------

# Get enabled tables from configuration
enabled_tables = config_reader.get_enabled_tables()

# Create bronze tables dynamically
for table_config in enabled_tables:
    table_name = table_config.get("source_name")
    logger.info(f"Creating bronze pipeline dataset for: {table_name}")
    
    # Create the DLT table definition
    bronze_layer.create_dlt_bronze_table(table_config)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer - Data Cleansing & Validation
# MAGIC 
# MAGIC Create silver tables with data quality expectations

# COMMAND ----------

# Create silver tables dynamically with DQ expectations
for table_config in enabled_tables:
    table_name = table_config.get("source_name")
    logger.info(f"Creating silver pipeline dataset for: {table_name}")
    
    # Create the DLT table with expectations
    silver_layer.create_dlt_silver_table(table_config)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Layer - Business Aggregations
# MAGIC 
# MAGIC Create gold tables/views with business logic

# COMMAND ----------

# Get gold transformations from configuration
gold_transformations = config_reader.get_gold_transformations()

# Create gold tables dynamically
for transformation_config in gold_transformations:
    if not transformation_config.get("enabled", True):
        continue
    
    transformation_name = transformation_config.get("name")
    logger.info(f"Creating gold pipeline dataset for: {transformation_name}")
    
    # Determine if it should be a table or view
    table_type = transformation_config.get("table_type", "table")
    
    # Create the DLT table/view definition
    gold_layer.create_dlt_gold_table(transformation_config, table_type)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pipeline Metadata & Monitoring
# MAGIC 
# MAGIC The pipeline automatically tracks:
# MAGIC - Data quality metrics
# MAGIC - Lineage information
# MAGIC - Execution history
# MAGIC - Row-level expectations results
# MAGIC 
# MAGIC View these in the Lakeflow Pipelines UI after pipeline execution.
