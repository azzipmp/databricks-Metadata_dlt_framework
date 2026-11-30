# Databricks notebook source
# MAGIC %md
# MAGIC # Metadata-Driven ETL Framework - Main Pipeline
# MAGIC 
# MAGIC This notebook orchestrates the complete ETL pipeline across Bronze, Silver, and Gold layers.
# MAGIC 
# MAGIC ## Features:
# MAGIC - Metadata-driven configuration
# MAGIC - Data Quality validation with configurable rules
# MAGIC - Bronze: Raw data ingestion
# MAGIC - Silver: Data cleansing and validation
# MAGIC - Gold: Business-level aggregations
# MAGIC 
# MAGIC ## Configuration:
# MAGIC - Config files located in /dbfs/config/
# MAGIC - Supports parallel processing
# MAGIC - Automatic retry logic

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Setup and Imports

# COMMAND ----------

import sys
import os

# Add src directory to path
sys.path.append('/Workspace/databricks-etl-framework/src')

from orchestrator import ETLOrchestrator
from utils.logger import get_logger

# Initialize logger
logger = get_logger("main_pipeline", "INFO")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Configuration

# COMMAND ----------

# Set configuration path
CONFIG_PATH = "/Workspace/databricks-etl-framework/config"

# Pipeline parameters
dbutils.widgets.text("layers", "bronze,silver,gold", "Layers to Run")
dbutils.widgets.text("tables", "", "Specific Tables (comma-separated, empty for all)")
dbutils.widgets.dropdown("log_level", "INFO", ["DEBUG", "INFO", "WARNING", "ERROR"], "Log Level")

# Get parameters
layers_param = dbutils.widgets.get("layers")
tables_param = dbutils.widgets.get("tables")
log_level = dbutils.widgets.get("log_level")

# Parse parameters
layers_to_run = [l.strip() for l in layers_param.split(",") if l.strip()]
tables_to_run = [t.strip() for t in tables_param.split(",") if t.strip()] if tables_param else None

logger.info(f"Layers to run: {layers_to_run}")
logger.info(f"Tables to run: {tables_to_run or 'ALL'}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Initialize Orchestrator

# COMMAND ----------

# Create orchestrator with current Spark session
orchestrator = ETLOrchestrator(CONFIG_PATH, spark)

logger.info("ETL Orchestrator initialized successfully")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Create Databases

# COMMAND ----------

orchestrator.create_databases()
logger.info("Databases created/verified")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Run ETL Pipeline

# COMMAND ----------

# Run the full pipeline
pipeline_results = orchestrator.run_full_pipeline(
    table_names=tables_to_run,
    layers=layers_to_run
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Display Results

# COMMAND ----------

import json
from pyspark.sql import Row

# Display pipeline summary
print("=" * 80)
print("PIPELINE EXECUTION RESULTS")
print("=" * 80)
print(f"Status: {pipeline_results['status']}")
print(f"Duration: {pipeline_results['duration_seconds']:.2f} seconds")
print(f"Start Time: {pipeline_results['start_time']}")
print(f"End Time: {pipeline_results['end_time']}")
print("=" * 80)

# Display layer-wise results
for layer, results in pipeline_results.get("layers", {}).items():
    print(f"\n{layer.upper()} LAYER RESULTS:")
    print("-" * 80)
    
    for result in results:
        status_icon = "✓" if result["status"] == "success" else "✗"
        table_or_transform = result.get("table") or result.get("transformation")
        row_count = result.get("row_count", "N/A")
        duration = result.get("duration_seconds", 0)
        
        print(f"{status_icon} {table_or_transform}: {row_count} rows, {duration:.2f}s")
        
        if result["status"] == "failed":
            print(f"  Error: {result.get('error', 'Unknown error')}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Create Results DataFrame (Optional)

# COMMAND ----------

# Convert results to DataFrame for analysis
results_data = []

for layer, layer_results in pipeline_results.get("layers", {}).items():
    for result in layer_results:
        results_data.append({
            "layer": layer,
            "table_or_transformation": result.get("table") or result.get("transformation"),
            "status": result["status"],
            "row_count": result.get("row_count"),
            "duration_seconds": result.get("duration_seconds"),
            "error": result.get("error"),
            "timestamp": result.get("timestamp")
        })

if results_data:
    results_df = spark.createDataFrame(results_data)
    display(results_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Check Data Quality Metrics

# COMMAND ----------

# Query DQ metrics if available
try:
    dq_metrics_df = spark.sql("""
        SELECT 
            table_name,
            execution_timestamp,
            total_records,
            passed_records,
            failed_records,
            pass_rate,
            rules_executed,
            rules_passed,
            rules_failed
        FROM audit.dq_metrics
        ORDER BY execution_timestamp DESC
        LIMIT 100
    """)
    
    print("\nData Quality Metrics:")
    display(dq_metrics_df)
    
except Exception as e:
    logger.warning(f"Could not retrieve DQ metrics: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Pipeline Status

# COMMAND ----------

# Exit with appropriate status
if pipeline_results["status"] == "failed":
    dbutils.notebook.exit(json.dumps({"status": "failed", "error": pipeline_results.get("error")}))
else:
    dbutils.notebook.exit(json.dumps({"status": "success", "duration": pipeline_results["duration_seconds"]}))
