# Databricks notebook source
# MAGIC %md
# MAGIC # CSV and JSON File Ingestion Example
# MAGIC 
# MAGIC This notebook demonstrates how to ingest CSV and JSON files using the metadata-driven ETL framework.
# MAGIC 
# MAGIC ## Features Demonstrated:
# MAGIC - CSV file ingestion with custom delimiters and options
# MAGIC - JSON file ingestion (single-line and multi-line)
# MAGIC - External table ingestion
# MAGIC - Schema enforcement and type casting
# MAGIC - Metadata enrichment

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

import sys
import json
sys.path.append("/Workspace/databricks-etl-framework/src")

from orchestrator import ETLOrchestrator
from utils.config_reader import ConfigReader
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# Note: spark, dbutils, and display are global variables provided by Databricks runtime
# They are available in all Databricks notebook cells

# Initialize configuration
config_path = "/Workspace/databricks-etl-framework/config"
config_reader = ConfigReader(config_path)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Example 1: Generate Sample CSV Data

# COMMAND ----------

# Create sample CSV data for transactions
csv_data = """transaction_id,customer_id,product_id,transaction_date,quantity,unit_price,total_amount,payment_type,store_id
T001,C001,P001,2024-01-01,2,25.99,51.98,credit_card,S001
T002,C002,P002,2024-01-01,1,99.99,99.99,debit_card,S001
T003,C001,P003,2024-01-02,3,15.50,46.50,credit_card,S002
T004,C003,P001,2024-01-02,1,25.99,25.99,cash,S001
T005,C002,P004,2024-01-03,2,49.99,99.98,credit_card,S003"""

# Write to DBFS
dbutils.fs.put("/mnt/raw/transactions/transactions.csv", csv_data, overwrite=True)

print("✓ Sample CSV file created at /mnt/raw/transactions/transactions.csv")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Example 2: Generate Sample JSON Data

# COMMAND ----------

# Create sample JSON data for events (newline-delimited)
events = [
    {
        "event_id": "E001",
        "event_type": "page_view",
        "event_timestamp": "2024-01-01T10:30:00.000Z",
        "user_id": "U001",
        "session_id": "S001",
        "page_url": "/home",
        "referrer": "https://google.com",
        "device_type": "desktop",
        "browser": "chrome",
        "ip_address": "192.168.1.1"
    },
    {
        "event_id": "E002",
        "event_type": "click",
        "event_timestamp": "2024-01-01T10:31:00.000Z",
        "user_id": "U001",
        "session_id": "S001",
        "page_url": "/products",
        "referrer": "/home",
        "device_type": "desktop",
        "browser": "chrome",
        "ip_address": "192.168.1.1"
    },
    {
        "event_id": "E003",
        "event_type": "purchase",
        "event_timestamp": "2024-01-01T10:35:00.000Z",
        "user_id": "U001",
        "session_id": "S001",
        "page_url": "/checkout",
        "referrer": "/cart",
        "device_type": "desktop",
        "browser": "chrome",
        "ip_address": "192.168.1.1"
    },
    {
        "event_id": "E004",
        "event_type": "page_view",
        "event_timestamp": "2024-01-01T11:00:00.000Z",
        "user_id": "U002",
        "session_id": "S002",
        "page_url": "/home",
        "referrer": "https://bing.com",
        "device_type": "mobile",
        "browser": "safari",
        "ip_address": "192.168.1.2"
    }
]

# Convert to newline-delimited JSON
json_content = '\n'.join([json.dumps(event) for event in events])

# Write to DBFS
dbutils.fs.put("/mnt/raw/events/events.json", json_content, overwrite=True)

print("✓ Sample JSON file created at /mnt/raw/events/events.json")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Example 3: Create External Table

# COMMAND ----------

# Create external database if not exists
spark.sql("CREATE DATABASE IF NOT EXISTS external_db")

# Create sample inventory data
inventory_data = [
    ("INV001", "P001", "W001", 100, 10, 90, "2024-03-10", "2024-03-10T08:00:00"),
    ("INV002", "P002", "W001", 200, 25, 175, "2024-03-10", "2024-03-10T08:00:00"),
    ("INV003", "P003", "W002", 150, 15, 135, "2024-03-10", "2024-03-10T08:00:00"),
    ("INV004", "P004", "W003", 300, 50, 250, "2024-03-10", "2024-03-10T08:00:00")
]

# Schema is defined at top of notebook with other imports
inventory_schema = StructType([
    StructField("inventory_id", StringType(), False),
    StructField("product_id", StringType(), False),
    StructField("warehouse_id", StringType(), False),
    StructField("quantity_on_hand", IntegerType(), False),
    StructField("quantity_reserved", IntegerType(), False),
    StructField("quantity_available", IntegerType(), False),
    StructField("snapshot_date", StringType(), False),
    StructField("last_updated", StringType(), False)
])

inventory_df = spark.createDataFrame(inventory_data, inventory_schema)

# Write to location
inventory_df.write.format("parquet").mode("overwrite").save("/mnt/external/inventory/")

# Create external table
spark.sql("""
    CREATE TABLE IF NOT EXISTS external_db.inventory_table (
        inventory_id STRING,
        product_id STRING,
        warehouse_id STRING,
        quantity_on_hand INT,
        quantity_reserved INT,
        quantity_available INT,
        snapshot_date DATE,
        last_updated TIMESTAMP
    )
    USING PARQUET
    LOCATION '/mnt/external/inventory/'
""")

print("✓ External table created: external_db.inventory_table")
print(f"  Row count: {spark.table('external_db.inventory_table').count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Example 4: Ingest CSV Files to Bronze Layer

# COMMAND ----------

# Initialize orchestrator
orchestrator = ETLOrchestrator(config_path, spark)

# Ingest CSV transactions
print("Ingesting CSV transactions to bronze layer...")
csv_results = orchestrator.run_bronze_layer(table_names=["transactions"])

# Display results
for result in csv_results:
    print(f"\nTable: {result['table']}")
    print(f"Status: {result['status']}")
    print(f"Rows: {result['row_count']}")
    print(f"Duration: {result['duration_seconds']:.2f}s")

# COMMAND ----------

# Verify CSV ingestion
print("Bronze table data:")
display(spark.table("bronze.transactions"))

# COMMAND ----------

# Check schema and metadata columns
print("\nSchema of bronze.transactions:")
spark.table("bronze.transactions").printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Example 5: Ingest JSON Files to Bronze Layer

# COMMAND ----------

# Ingest JSON events
print("Ingesting JSON events to bronze layer...")
json_results = orchestrator.run_bronze_layer(table_names=["events"])

# Display results
for result in json_results:
    print(f"\nTable: {result['table']}")
    print(f"Status: {result['status']}")
    print(f"Rows: {result['row_count']}")
    print(f"Duration: {result['duration_seconds']:.2f}s")

# COMMAND ----------

# Verify JSON ingestion
print("Bronze table data:")
display(spark.table("bronze.events"))

# COMMAND ----------

# Check schema
print("\nSchema of bronze.events:")
spark.table("bronze.events").printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Example 6: Ingest from External Table to Bronze Layer

# COMMAND ----------

# Ingest from external table
print("Ingesting from external table to bronze layer...")
external_results = orchestrator.run_bronze_layer(table_names=["inventory"])

# Display results
for result in external_results:
    print(f"\nTable: {result['table']}")
    print(f"Status: {result['status']}")
    print(f"Rows: {result['row_count']}")
    print(f"Duration: {result['duration_seconds']:.2f}s")

# COMMAND ----------

# Verify external table ingestion
print("Bronze table data:")
display(spark.table("bronze.inventory"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Example 7: Verify Metadata Enrichment

# COMMAND ----------

# Check metadata columns added by the framework
print("Metadata columns in bronze.transactions:")
metadata_df = spark.table("bronze.transactions").select(
    "transaction_id",
    "ingestion_timestamp",
    "source_file",
    "ingestion_date",
    "source_system",
    "etl_insert_timestamp",
    "etl_process_date",
    "etl_layer"
)
display(metadata_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Example 8: Query Statistics

# COMMAND ----------

print("=== Bronze Layer Statistics ===\n")

tables = ["bronze.transactions", "bronze.events", "bronze.inventory"]

for table in tables:
    try:
        count = spark.table(table).count()
        print(f"{table}: {count} rows")
    except Exception as e:
        print(f"{table}: Not found or error - {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC 
# MAGIC This notebook demonstrated:
# MAGIC 
# MAGIC 1. ✓ **CSV Ingestion**: Loaded transactions from CSV files with schema enforcement
# MAGIC 2. ✓ **JSON Ingestion**: Loaded events from JSON files with timestamp parsing
# MAGIC 3. ✓ **External Tables**: Loaded inventory data from external table
# MAGIC 4. ✓ **Schema Casting**: Automatic type casting based on configured schema
# MAGIC 5. ✓ **Metadata Enrichment**: Added ingestion timestamps, source files, and audit columns
# MAGIC 6. ✓ **Format-Specific Options**: Used custom read options for each format
# MAGIC 
# MAGIC ### Next Steps:
# MAGIC - Process these bronze tables through silver layer with data quality checks
# MAGIC - Create gold layer aggregations for analytics
# MAGIC - Configure incremental loads for production use
