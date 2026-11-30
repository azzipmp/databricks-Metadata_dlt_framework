# Example: How to Use the ETL Framework

This guide provides practical examples of using the metadata-driven ETL framework.

## Example 1: Running the Complete Pipeline

### Using Databricks Notebook

```python
from orchestrator import ETLOrchestrator

# Initialize orchestrator
config_path = "/Workspace/databricks-etl-framework/config"
orchestrator = ETLOrchestrator(config_path, spark)

# Run full pipeline
results = orchestrator.run_full_pipeline()

# Check results
print(f"Pipeline status: {results['status']}")
```

### Using Command Line (Databricks Job)

```bash
databricks jobs create --json '{
  "name": "Metadata-Driven ETL",
  "tasks": [{
    "task_key": "run_etl",
    "notebook_task": {
      "notebook_path": "/Workspace/databricks-etl-framework/notebooks/01_main_pipeline"
    },
    "cluster": {...}
  }]
}'
```

## Example 2: Ingesting CSV Files

### Configure CSV Source

Edit `config/metadata/table_config.json`:

```json
{
  "source_name": "transactions",
  "source_type": "csv",
  "source_path": "/mnt/raw/transactions/*.csv",
  "bronze_table": "bronze.transactions",
  "silver_table": "silver.transactions",
  "gold_tables": ["gold.transaction_summary"],
  "primary_key": ["transaction_id"],
  "partition_columns": ["transaction_date"],
  "schema": {
    "transaction_id": "string",
    "customer_id": "string",
    "product_id": "string",
    "transaction_date": "date",
    "quantity": "int",
    "unit_price": "decimal(10,2)",
    "total_amount": "decimal(10,2)",
    "payment_type": "string",
    "store_id": "string"
  },
  "read_options": {
    "header": "true",
    "inferSchema": "false",
    "delimiter": ",",
    "nullValue": "NULL",
    "dateFormat": "yyyy-MM-dd",
    "escape": "\\\"",
    "encoding": "UTF-8"
  },
  "dq_rules": ["not_null_transaction_id", "positive_amount"],
  "enabled": true
}
```

### Run Bronze Layer for CSV

```python
# Process CSV files
orchestrator.run_bronze_layer(table_names=["transactions"])
```

### Supported CSV Options

- `header`: Whether the first line is a header (default: "true")
- `inferSchema`: Automatically infer data types (default: "true")
- `delimiter`: Field delimiter (default: ",")
- `quote`: Character for quoted strings (default: "\"")
- `escape`: Escape character (default: "\\")
- `nullValue`: String representation of null values
- `dateFormat`: Format for date columns
- `timestampFormat`: Format for timestamp columns
- `encoding`: File encoding (default: "UTF-8")
- `mode`: Parse mode - PERMISSIVE, DROPMALFORMED, FAILFAST

## Example 3: Ingesting JSON Files

### Configure JSON Source

Edit `config/metadata/table_config.json`:

```json
{
  "source_name": "events",
  "source_type": "json",
  "source_path": "/mnt/raw/events/*.json",
  "bronze_table": "bronze.events",
  "silver_table": "silver.events",
  "gold_tables": ["gold.event_metrics"],
  "primary_key": ["event_id"],
  "partition_columns": ["event_date"],
  "schema": {
    "event_id": "string",
    "event_type": "string",
    "event_timestamp": "timestamp",
    "user_id": "string",
    "session_id": "string",
    "page_url": "string",
    "referrer": "string",
    "device_type": "string",
    "browser": "string",
    "ip_address": "string"
  },
  "read_options": {
    "multiLine": "false",
    "mode": "PERMISSIVE",
    "columnNameOfCorruptRecord": "_corrupt_record",
    "dateFormat": "yyyy-MM-dd",
    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSZZ"
  },
  "dq_rules": ["not_null_event_id"],
  "enabled": true
}
```

### Run Bronze Layer for JSON

```python
# Process JSON files
orchestrator.run_bronze_layer(table_names=["events"])
```

### Supported JSON Options

- `multiLine`: Whether JSON records span multiple lines (default: "false")
- `mode`: Parse mode - PERMISSIVE, DROPMALFORMED, FAILFAST
- `columnNameOfCorruptRecord`: Column name for malformed records
- `dateFormat`: Format for date columns
- `timestampFormat`: Format for timestamp columns
- `primitivesAsString`: Infer primitive types as strings
- `allowComments`: Allow comments in JSON
- `allowUnquotedFieldNames`: Allow unquoted field names

### Multi-line JSON Example

For JSON objects spanning multiple lines:

```json
{
  "read_options": {
    "multiLine": "true"
  }
}
```

## Example 4: Ingesting from External Tables

### Configure External Table Source

Edit `config/metadata/table_config.json`:

```json
{
  "source_name": "inventory",
  "source_type": "external",
  "source_path": "external_db.inventory_table",
  "bronze_table": "bronze.inventory",
  "silver_table": "silver.inventory",
  "gold_tables": ["gold.inventory_levels"],
  "primary_key": ["inventory_id"],
  "partition_columns": ["snapshot_date"],
  "schema": {
    "inventory_id": "string",
    "product_id": "string",
    "warehouse_id": "string",
    "quantity_on_hand": "int",
    "quantity_reserved": "int",
    "quantity_available": "int",
    "snapshot_date": "date",
    "last_updated": "timestamp"
  },
  "read_options": {},
  "dq_rules": ["not_null_inventory_id", "not_null_product_id"],
  "enabled": true
}
```

### Create External Table (One-time Setup)

```sql
-- Create external table pointing to existing data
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
LOCATION '/mnt/external/inventory/';

-- Verify table
SELECT COUNT(*) FROM external_db.inventory_table;
```

### Run Bronze Layer for External Table

```python
# Process external table
orchestrator.run_bronze_layer(table_names=["inventory"])
```

## Example 5: Processing Specific Tables

## Example 6: Bronze Layer Only

```python
# Process only customers and orders tables
orchestrator.run_bronze_layer(table_names=["customers", "orders"])
```

### Silver Layer with DQ Validation

```python
# Process and validate specific table
results = orchestrator.run_silver_layer(table_names=["customers"])

# Check DQ metrics
for result in results:
    if result['status'] == 'success':
        print(f"Processed {result['row_count']} rows")
```

## Example 7: Custom Data Quality Rules

### Adding a New Rule

Edit `config/metadata/dq_rules.json`:

```json
{
  "rule_id": "valid_phone_format",
  "rule_name": "Valid Phone Format",
  "rule_type": "regex",
  "column": "phone",
  "pattern": "^\\d{3}-\\d{3}-\\d{4}$",
  "severity": "medium",
  "action": "warn",
  "description": "Phone must be in format XXX-XXX-XXXX"
}
```

### Apply to Table

Edit `config/metadata/table_config.json`:

```json
{
  "source_name": "customers",
  "dq_rules": [
    "not_null_customer_id",
    "valid_email_format",
    "valid_phone_format"  // Add new rule
  ]
}
```

## Example 8: Custom Silver Transformation

### Add Transformation Config

```json
{
  "name": "customers_silver",
  "source_table": "bronze.customers",
  "target_table": "silver.customers",
  "transformation_type": "cleansing",
  "transformations": [
    {
      "type": "trim",
      "columns": ["first_name", "last_name"]
    },
    {
      "type": "add_calculated_column",
      "columns": {
        "full_name": "concat(first_name, ' ', last_name)",
        "age": "year(current_date()) - year(birth_date)"
      }
    }
  ]
}
```

## Example 9: Complex Gold Aggregation

### Customer Lifetime Value

```json
{
  "name": "customer_lifetime_value",
  "source_tables": ["silver.customers", "silver.orders"],
  "target_table": "gold.customer_ltv",
  "transformation_type": "aggregation",
  "join_conditions": [
    {
      "left_table": "silver.customers",
      "right_table": "silver.orders",
      "join_type": "left",
      "join_keys": ["customer_id"]
    }
  ],
  "transformations": [
    {
      "type": "add_date_columns",
      "source_column": "order_date",
      "date_parts": ["year", "month"]
    }
  ],
  "aggregations": [
    {
      "column": "total_amount",
      "function": "sum",
      "alias": "lifetime_value"
    },
    {
      "column": "order_id",
      "function": "count",
      "alias": "order_count"
    },
    {
      "column": "order_date",
      "function": "max",
      "alias": "last_purchase_date"
    }
  ],
  "group_by": ["customer_id", "first_name", "last_name", "email"],
  "filters": ["dq_status = 'passed'"],
  "enabled": true
}
```

## Example 10: Incremental Processing

### Partition-Based Incremental Load

```python
# Configure partition in table_config.json
{
  "source_name": "transactions",
  "partition_columns": ["transaction_date"],
  "source_path": "/mnt/raw/transactions"
}

# Process specific partition
from pyspark.sql.functions import col

config = config_reader.get_table_config("transactions")
bronze = BronzeTransformation(spark, config_reader)

# Read only recent data
df = spark.read.format("delta").load(config['source_path'])
df_filtered = df.filter(col("transaction_date") == "2024-03-09")

# Continue with transformation...
```

## Example 11: Monitoring and Alerts

### Query DQ Metrics

```sql
-- Daily DQ summary
SELECT 
    DATE(execution_timestamp) as date,
    table_name,
    AVG(pass_rate) as avg_pass_rate,
    SUM(failed_records) as total_failures
FROM audit.dq_metrics
WHERE execution_timestamp >= current_date() - INTERVAL 7 DAYS
GROUP BY DATE(execution_timestamp), table_name
ORDER BY date DESC, avg_pass_rate ASC
```

### Create Alert Query

```sql
-- Find tables with low DQ pass rates
SELECT 
    table_name,
    execution_timestamp,
    pass_rate,
    failed_records
FROM audit.dq_metrics
WHERE pass_rate < 95.0
    AND execution_timestamp >= current_timestamp() - INTERVAL 1 DAY
ORDER BY pass_rate ASC
```

## Example 8: Error Handling

### Retry Logic

```python
from orchestrator import ETLOrchestrator
import time

def run_with_retry(orchestrator, max_retries=3):
    for attempt in range(max_retries):
        try:
            results = orchestrator.run_full_pipeline()
            if results['status'] == 'completed':
                return results
        except Exception as e:
            if attempt < max_retries - 1:
                wait_time = 2 ** attempt * 60  # Exponential backoff
                print(f"Attempt {attempt + 1} failed. Retrying in {wait_time}s...")
                time.sleep(wait_time)
            else:
                raise

orchestrator = ETLOrchestrator(config_path, spark)
results = run_with_retry(orchestrator)
```

## Example 9: Testing Individual Components

### Test Bronze Layer

```python
# Test bronze transformation for single table
config_reader = ConfigReader("/Workspace/databricks-etl-framework/config")
bronze = BronzeTransformation(spark, config_reader)

table_config = config_reader.get_table_config("customers")
result = bronze.execute(table_config)

assert result['status'] == 'success'
assert result['row_count'] > 0
```

### Test Data Quality

```python
from dq.dq_engine import DataQualityEngine

dq_engine = DataQualityEngine(spark, config_reader)
table_config = config_reader.get_table_config("customers")

# Load test data
test_df = spark.read.table("bronze.customers").limit(100)

# Validate
validated_df, metrics = dq_engine.validate_dataframe(test_df, table_config)

print(f"Pass rate: {metrics['pass_rate']}%")
print(f"Failed records: {metrics['failed_records']}")
```

## Example 10: Scheduling with Databricks Workflows

### Create Workflow JSON

```json
{
  "name": "Daily ETL Pipeline",
  "schedule": {
    "quartz_cron_expression": "0 0 2 * * ?",
    "timezone_id": "UTC"
  },
  "tasks": [
    {
      "task_key": "bronze_layer",
      "notebook_task": {
        "notebook_path": "/Workspace/databricks-etl-framework/notebooks/02_bronze_layer",
        "base_parameters": {
          "table_name": "customers"
        }
      }
    },
    {
      "task_key": "silver_layer",
      "depends_on": [{"task_key": "bronze_layer"}],
      "notebook_task": {
        "notebook_path": "/Workspace/databricks-etl-framework/notebooks/03_silver_layer",
        "base_parameters": {
          "table_name": "customers"
        }
      }
    },
    {
      "task_key": "gold_layer",
      "depends_on": [{"task_key": "silver_layer"}],
      "notebook_task": {
        "notebook_path": "/Workspace/databricks-etl-framework/notebooks/04_gold_layer",
        "base_parameters": {
          "transformation_name": "customer_summary"
        }
      }
    }
  ]
}
```

## Example 11: Custom Logger Usage

```python
from utils.logger import get_logger

# Create custom logger
logger = get_logger("my_custom_process", "DEBUG")

# Log with context
logger.info(
    "Processing batch",
    batch_id="batch_123",
    record_count=1000,
    source="kafka"
)

# Log transformation progress
logger.log_transformation_start("custom", "my_table")
# ... do work ...
logger.log_transformation_end("custom", "my_table", 1000, 45.2)
```

## Example 12: Dynamic Configuration

```python
# Load base configuration
config_reader = ConfigReader(config_path)

# Override for specific environment
env = "prod"
if env == "prod":
    # Use production paths
    storage_config = config_reader.get_storage_config()
    storage_config['bronze_path'] = "/mnt/prod/bronze"
    storage_config['silver_path'] = "/mnt/prod/silver"
    storage_config['gold_path'] = "/mnt/prod/gold"
```

## Tips and Best Practices

1. **Start Small**: Test with a single table before running full pipeline
2. **Monitor DQ**: Set up alerts for DQ metrics below threshold
3. **Use Partitions**: Leverage partitioning for large datasets
4. **Optimize**: Run OPTIMIZE and VACUUM regularly on Delta tables
5. **Version Control**: Keep configuration files in Git
6. **Documentation**: Document custom transformations and business logic
7. **Testing**: Create test data and validate transformations
8. **Incremental**: Use incremental processing for large datasets
9. **Logging**: Use appropriate log levels (DEBUG for development, INFO for production)
10. **Error Handling**: Implement retry logic for transient failures
