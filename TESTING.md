# Testing Guide

## Overview

This guide covers testing strategies for the metadata-driven ETL framework.

## Metadata-Driven Configuration Tests

The repository includes a local pytest suite that reads the test cases in
[`tests/metadata_test_cases.json`](./tests/metadata_test_cases.json). The cases
validate table contracts, primary keys and partition columns, DQ rule references,
transformation source links, and supported transformation types. Add a case to
that JSON file to enable another check of a supported type; the same runner is
used for every case.

Run from the repository root:

```powershell
python -m pip install -r requirements.txt
python -m pytest -v
```

Run just the metadata contract suite:

```powershell
python -m pytest -v tests/test_metadata_contracts.py
```

These are pre-deployment metadata checks and do not require a Spark session or
access to Databricks data. They do not execute the DLT/Lakeflow pipeline itself;
data integration tests require a Databricks pipeline environment and test data.

## Unit Testing

### Testing Configuration Reader

```python
# test_config_reader.py
import pytest
from utils.config_reader import ConfigReader

def test_config_reader_initialization():
    config_reader = ConfigReader("/path/to/config")
    assert config_reader.pipeline_config is not None
    assert config_reader.table_config is not None

def test_get_enabled_tables():
    config_reader = ConfigReader("/path/to/config")
    tables = config_reader.get_enabled_tables()
    assert len(tables) > 0
    assert all(t.get("enabled", True) for t in tables)

def test_get_table_config():
    config_reader = ConfigReader("/path/to/config")
    config = config_reader.get_table_config("customers")
    assert config is not None
    assert config["source_name"] == "customers"
```

### Testing DQ Engine

```python
# test_dq_engine.py
import pytest
from pyspark.sql import SparkSession
from dq.dq_engine import DataQualityEngine

@pytest.fixture
def spark():
    return SparkSession.builder.appName("test").getOrCreate()

def test_not_null_rule(spark):
    # Create test data
    data = [
        ("C001", "test@example.com"),
        ("C002", None),
        (None, "test2@example.com")
    ]
    df = spark.createDataFrame(data, ["customer_id", "email"])
    
    # Create rule
    rule = {
        "rule_id": "test_not_null",
        "rule_type": "not_null",
        "column": "customer_id",
        "severity": "critical",
        "action": "fail"
    }
    
    # Apply rule
    dq_engine = DataQualityEngine(spark, config_reader)
    result_df, metrics = dq_engine._apply_rule(df, rule, "test_table")
    
    # Assertions
    assert metrics["violation_count"] == 1
    assert not metrics["passed"]

def test_regex_rule(spark):
    data = [
        ("test@example.com",),
        ("invalid-email",),
        ("another@test.com",)
    ]
    df = spark.createDataFrame(data, ["email"])
    
    rule = {
        "rule_id": "test_regex",
        "rule_type": "regex",
        "column": "email",
        "pattern": "^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$",
        "severity": "high",
        "action": "quarantine"
    }
    
    dq_engine = DataQualityEngine(spark, config_reader)
    result_df, metrics = dq_engine._apply_rule(df, rule, "test_table")
    
    assert metrics["violation_count"] == 1
```

## Integration Testing

### Test CSV Source Ingestion

```python
# test_csv_ingestion.py
from bronze.bronze_layer import BronzeTransformation
import os

def test_csv_source_ingestion(spark, tmp_path):
    # Create test CSV file
    csv_data = """transaction_id,customer_id,amount,date
T001,C001,100.50,2024-01-01
T002,C002,200.75,2024-01-02
T003,C001,50.25,2024-01-03"""
    
    csv_path = os.path.join(tmp_path, "test_transactions.csv")
    with open(csv_path, 'w') as f:
        f.write(csv_data)
    
    # Configure table for CSV
    table_config = {
        "source_name": "test_transactions",
        "source_type": "csv",
        "source_path": csv_path,
        "bronze_table": "bronze.test_transactions",
        "partition_columns": [],
        "schema": {
            "transaction_id": "string",
            "customer_id": "string",
            "amount": "decimal(10,2)",
            "date": "date"
        },
        "read_options": {
            "header": "true",
            "delimiter": ",",
            "dateFormat": "yyyy-MM-dd"
        }
    }
    
    config_reader = ConfigReader("/path/to/config")
    bronze = BronzeTransformation(spark, config_reader)
    
    # Execute transformation
    result = bronze.execute(table_config)
    
    # Verify results
    assert result["status"] == "success"
    assert result["row_count"] == 3
    
    # Verify data types
    result_df = spark.table("bronze.test_transactions")
    schema_dict = {field.name: field.dataType.simpleString() 
                   for field in result_df.schema}
    
    assert schema_dict["transaction_id"] == "string"
    assert schema_dict["customer_id"] == "string"
    assert "decimal" in schema_dict["amount"]
    assert schema_dict["date"] == "date"
    
    # Verify metadata columns added
    assert "ingestion_timestamp" in result_df.columns
    assert "source_file" in result_df.columns

def test_csv_with_special_characters(spark, tmp_path):
    # Test CSV with special delimiters and quotes
    csv_data = """id|name|description
1|"Product A"|"Contains, commas and ""quotes"""
2|"Product B"|"Simple description"""
    
    csv_path = os.path.join(tmp_path, "test_special.csv")
    with open(csv_path, 'w') as f:
        f.write(csv_data)
    
    table_config = {
        "source_name": "test_special",
        "source_type": "csv",
        "source_path": csv_path,
        "bronze_table": "bronze.test_special",
        "partition_columns": [],
        "schema": {
            "id": "int",
            "name": "string",
            "description": "string"
        },
        "read_options": {
            "header": "true",
            "delimiter": "|",
            "quote": "\"",
            "escape": "\""
        }
    }
    
    config_reader = ConfigReader("/path/to/config")
    bronze = BronzeTransformation(spark, config_reader)
    result = bronze.execute(table_config)
    
    assert result["status"] == "success"
    assert result["row_count"] == 2
```

### Test JSON Source Ingestion

```python
# test_json_ingestion.py
from bronze.bronze_layer import BronzeTransformation
import json
import os

def test_json_source_ingestion(spark, tmp_path):
    # Create test JSON file (newline-delimited)
    events = [
        {"event_id": "E001", "event_type": "click", "user_id": "U001", "timestamp": "2024-01-01T10:30:00Z"},
        {"event_id": "E002", "event_type": "view", "user_id": "U002", "timestamp": "2024-01-01T10:31:00Z"},
        {"event_id": "E003", "event_type": "purchase", "user_id": "U001", "timestamp": "2024-01-01T10:32:00Z"}
    ]
    
    json_path = os.path.join(tmp_path, "test_events.json")
    with open(json_path, 'w') as f:
        for event in events:
            f.write(json.dumps(event) + '\n')
    
    # Configure table for JSON
    table_config = {
        "source_name": "test_events",
        "source_type": "json",
        "source_path": json_path,
        "bronze_table": "bronze.test_events",
        "partition_columns": [],
        "schema": {
            "event_id": "string",
            "event_type": "string",
            "user_id": "string",
            "timestamp": "timestamp"
        },
        "read_options": {
            "multiLine": "false",
            "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss'Z'"
        }
    }
    
    config_reader = ConfigReader("/path/to/config")
    bronze = BronzeTransformation(spark, config_reader)
    
    # Execute transformation
    result = bronze.execute(table_config)
    
    # Verify results
    assert result["status"] == "success"
    assert result["row_count"] == 3
    
    # Verify schema casting
    result_df = spark.table("bronze.test_events")
    schema_dict = {field.name: field.dataType.simpleString() 
                   for field in result_df.schema}
    assert schema_dict["timestamp"] == "timestamp"

def test_multiline_json_ingestion(spark, tmp_path):
    # Test multi-line JSON objects
    json_data = '''[
        {
            "event_id": "E001",
            "properties": {
                "category": "electronics",
                "price": 99.99
            }
        },
        {
            "event_id": "E002",
            "properties": {
                "category": "books",
                "price": 19.99
            }
        }
    ]'''
    
    json_path = os.path.join(tmp_path, "test_multiline.json")
    with open(json_path, 'w') as f:
        f.write(json_data)
    
    table_config = {
        "source_name": "test_multiline",
        "source_type": "json",
        "source_path": json_path,
        "bronze_table": "bronze.test_multiline",
        "partition_columns": [],
        "schema": {
            "event_id": "string",
            "properties": "struct<category:string,price:double>"
        },
        "read_options": {
            "multiLine": "true"
        }
    }
    
    config_reader = ConfigReader("/path/to/config")
    bronze = BronzeTransformation(spark, config_reader)
    result = bronze.execute(table_config)
    
    assert result["status"] == "success"
    assert result["row_count"] == 2
```

### Test External Table Ingestion

```python
# test_external_table_ingestion.py
from bronze.bronze_layer import BronzeTransformation

def test_external_table_ingestion(spark):
    # Create external table first
    spark.sql("""
        CREATE TABLE IF NOT EXISTS external_db.test_inventory (
            inventory_id STRING,
            product_id STRING,
            quantity INT,
            snapshot_date DATE
        )
        USING PARQUET
        LOCATION '/tmp/test_external_inventory'
    """)
    
    # Insert test data
    test_data = [
        ("INV001", "P001", 100, "2024-01-01"),
        ("INV002", "P002", 200, "2024-01-01")
    ]
    test_df = spark.createDataFrame(
        test_data, 
        ["inventory_id", "product_id", "quantity", "snapshot_date"]
    )
    test_df.write.format("parquet").mode("overwrite").save("/tmp/test_external_inventory")
    
    # Configure table for external source
    table_config = {
        "source_name": "test_inventory",
        "source_type": "external",
        "source_path": "external_db.test_inventory",
        "bronze_table": "bronze.test_inventory",
        "partition_columns": ["snapshot_date"],
        "schema": {
            "inventory_id": "string",
            "product_id": "string",
            "quantity": "int",
            "snapshot_date": "date"
        },
        "read_options": {}
    }
    
    config_reader = ConfigReader("/path/to/config")
    bronze = BronzeTransformation(spark, config_reader)
    
    # Execute transformation
    result = bronze.execute(table_config)
    
    # Verify results
    assert result["status"] == "success"
    assert result["row_count"] == 2
    
    # Verify data integrity
    result_df = spark.table("bronze.test_inventory")
    assert result_df.count() == 2
    assert "ingestion_timestamp" in result_df.columns
```

## Integration Testing

### Test Bronze Layer

```python
# test_bronze_layer.py
from bronze.bronze_layer import BronzeTransformation

def test_bronze_transformation(spark):
    config_reader = ConfigReader("/path/to/config")
    bronze = BronzeTransformation(spark, config_reader)
    
    # Create test data
    test_data = [
        ("C001", "John", "Doe"),
        ("C002", "Jane", "Smith")
    ]
    test_df = spark.createDataFrame(test_data, ["id", "first_name", "last_name"])
    test_df.write.format("delta").mode("overwrite").save("/tmp/test_source")
    
    # Configure table
    table_config = {
        "source_name": "test_table",
        "source_path": "/tmp/test_source",
        "source_type": "delta",
        "bronze_table": "bronze.test_table",
        "partition_columns": []
    }
    
    # Execute
    result = bronze.execute(table_config)
    
    # Verify
    assert result["status"] == "success"
    assert result["row_count"] == 2
    
    # Check metadata columns added
    result_df = spark.table("bronze.test_table")
    assert "ingestion_timestamp" in result_df.columns
    assert "etl_insert_timestamp" in result_df.columns
```

### Test Silver Layer

```python
# test_silver_layer.py
from silver.silver_layer import SilverTransformation

def test_silver_transformation_with_dq(spark):
    config_reader = ConfigReader("/path/to/config")
    silver = SilverTransformation(spark, config_reader)
    
    # Prepare bronze data
    bronze_data = [
        ("C001", "john@example.com", 100),
        ("C002", "invalid-email", 200),
        (None, "test@example.com", -50)
    ]
    bronze_df = spark.createDataFrame(bronze_data, ["customer_id", "email", "amount"])
    bronze_df.write.format("delta").mode("overwrite").saveAsTable("bronze.test_customers")
    
    table_config = {
        "source_name": "test_customers",
        "bronze_table": "bronze.test_customers",
        "silver_table": "silver.test_customers",
        "primary_key": ["customer_id"],
        "dq_rules": ["not_null_customer_id", "valid_email_format"]
    }
    
    # Execute
    result = silver.execute(table_config)
    
    # Verify
    assert result["status"] == "success"
    
    # Check DQ status
    result_df = spark.table("silver.test_customers")
    assert "dq_status" in result_df.columns
    
    passed_count = result_df.filter("dq_status = 'passed'").count()
    assert passed_count == 1  # Only first record should pass
```

### Test Gold Layer

```python
# test_gold_layer.py
from gold.gold_layer import GoldTransformation

def test_gold_aggregation(spark):
    config_reader = ConfigReader("/path/to/config")
    gold = GoldTransformation(spark, config_reader)
    
    # Prepare silver data
    orders_data = [
        ("C001", 100, "2024-01-01"),
        ("C001", 200, "2024-01-02"),
        ("C002", 150, "2024-01-01")
    ]
    orders_df = spark.createDataFrame(
        orders_data, 
        ["customer_id", "amount", "order_date"]
    )
    orders_df.write.format("delta").mode("overwrite").saveAsTable("silver.test_orders")
    
    transformation_config = {
        "name": "test_summary",
        "source_tables": ["silver.test_orders"],
        "target_table": "gold.test_summary",
        "transformation_type": "aggregation",
        "aggregations": [
            {"column": "amount", "function": "sum", "alias": "total_amount"},
            {"column": "amount", "function": "count", "alias": "order_count"}
        ],
        "group_by": ["customer_id"],
        "enabled": True
    }
    
    # Execute
    result = gold.execute_gold_transformation(transformation_config)
    
    # Verify
    assert result["status"] == "success"
    
    result_df = spark.table("gold.test_summary")
    assert result_df.count() == 2
    
    c001_row = result_df.filter("customer_id = 'C001'").collect()[0]
    assert c001_row["total_amount"] == 300
    assert c001_row["order_count"] == 2
```

## End-to-End Testing

### Full Pipeline Test

```python
# test_full_pipeline.py
from orchestrator import ETLOrchestrator

def test_full_pipeline(spark):
    # Setup test data
    setup_test_data(spark)
    
    # Initialize orchestrator
    config_path = "/path/to/test/config"
    orchestrator = ETLOrchestrator(config_path, spark)
    
    # Run pipeline
    results = orchestrator.run_full_pipeline(
        table_names=["test_customers"],
        layers=["bronze", "silver", "gold"]
    )
    
    # Verify overall status
    assert results["status"] == "completed"
    
    # Verify each layer
    assert results["layers"]["bronze"][0]["status"] == "success"
    assert results["layers"]["silver"][0]["status"] == "success"
    assert results["layers"]["gold"][0]["status"] == "success"
    
    # Verify data in each layer
    assert spark.table("bronze.test_customers").count() > 0
    assert spark.table("silver.test_customers").count() > 0
    assert spark.table("gold.test_customer_summary").count() > 0

def setup_test_data(spark):
    # Create test source data
    data = [
        ("C001", "John", "Doe", "john@example.com"),
        ("C002", "Jane", "Smith", "jane@example.com")
    ]
    df = spark.createDataFrame(data, ["id", "first_name", "last_name", "email"])
    df.write.format("delta").mode("overwrite").save("/tmp/test/raw/customers")
```

## Performance Testing

### Test Large Dataset Processing

```python
def test_performance_large_dataset(spark):
    # Generate large dataset
    large_df = spark.range(0, 10000000).selectExpr(
        "cast(id as string) as customer_id",
        "concat('customer', id, '@example.com') as email",
        "rand() * 1000 as amount"
    )
    
    large_df.write.format("delta").mode("overwrite").save("/tmp/large_test_data")
    
    # Measure processing time
    import time
    start_time = time.time()
    
    orchestrator = ETLOrchestrator(config_path, spark)
    results = orchestrator.run_bronze_layer(table_names=["large_test"])
    
    duration = time.time() - start_time
    
    # Assert performance requirements
    assert duration < 300  # Should complete within 5 minutes
    assert results[0]["status"] == "success"
```

## DQ Validation Testing

### Test All DQ Rule Types

```python
def test_all_dq_rules(spark):
    dq_engine = DataQualityEngine(spark, config_reader)
    
    # Test data with various violations
    test_data = [
        ("C001", "valid@email.com", 100, "active"),
        (None, "another@email.com", 200, "inactive"),  # null violation
        ("C003", "invalid-email", 50, "pending"),  # regex violation
        ("C004", "test@test.com", -10, "active"),  # range violation
        ("C005", "user@domain.com", 300, "invalid_status")  # allowed_values violation
    ]
    
    df = spark.createDataFrame(
        test_data,
        ["customer_id", "email", "amount", "status"]
    )
    
    table_config = {
        "source_name": "test",
        "dq_rules": [
            "not_null_customer_id",
            "valid_email_format",
            "positive_amount",
            "valid_status"
        ]
    }
    
    validated_df, metrics = dq_engine.validate_dataframe(df, table_config)
    
    # Verify metrics
    assert metrics["total_records"] == 5
    assert metrics["failed_records"] == 4
    assert metrics["pass_rate"] == 20.0
```

## Running Tests

### Using pytest

```bash
# Run all tests
pytest tests/

# Run specific test file
pytest tests/test_dq_engine.py

# Run with coverage
pytest --cov=src tests/

# Run with verbose output
pytest -v tests/
```

### In Databricks Notebook

```python
# Create test runner notebook
import sys
sys.path.append('/Workspace/databricks-etl-framework/src')

# Import test functions
from tests.test_bronze_layer import test_bronze_transformation
from tests.test_silver_layer import test_silver_transformation_with_dq

# Run tests
try:
    test_bronze_transformation(spark)
    print("✓ Bronze layer test passed")
    
    test_silver_transformation_with_dq(spark)
    print("✓ Silver layer test passed")
    
    print("\nAll tests passed!")
except AssertionError as e:
    print(f"✗ Test failed: {str(e)}")
except Exception as e:
    print(f"✗ Error running tests: {str(e)}")
```

## Test Data Cleanup

```python
def cleanup_test_data(spark):
    """Clean up test databases and tables"""
    spark.sql("DROP DATABASE IF EXISTS test_bronze CASCADE")
    spark.sql("DROP DATABASE IF EXISTS test_silver CASCADE")
    spark.sql("DROP DATABASE IF EXISTS test_gold CASCADE")
    
    # Clean up file system
    dbutils.fs.rm("/tmp/test", recurse=True)
```

## Continuous Integration

### Example GitHub Actions Workflow

```yaml
name: ETL Framework Tests

on: [push, pull_request]

jobs:
  test:
    runs-on: ubuntu-latest
    
    steps:
    - uses: actions/checkout@v2
    
    - name: Set up Python
      uses: actions/setup-python@v2
      with:
        python-version: '3.9'
    
    - name: Install dependencies
      run: |
        pip install pytest pytest-cov pyspark
        pip install -r requirements.txt
    
    - name: Run tests
      run: pytest tests/ --cov=src --cov-report=xml
    
    - name: Upload coverage
      uses: codecov/codecov-action@v2
```

## Best Practices

1. **Isolate Test Data**: Use separate databases/paths for testing
2. **Clean Up**: Always clean up test data after tests
3. **Mock External Dependencies**: Mock cloud storage, APIs, etc.
4. **Test Edge Cases**: Include null values, invalid data, empty datasets
5. **Performance Benchmarks**: Set and monitor performance thresholds
6. **Automated Testing**: Integrate tests into CI/CD pipeline
7. **Test Coverage**: Aim for >80% code coverage
8. **Documentation**: Document test scenarios and expected outcomes
