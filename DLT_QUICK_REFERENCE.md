# Spark Declarative Pipelines Quick Reference

## Common Pipeline Patterns

### Basic Table Definition
```python
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="my_table",
    comment="Description of the table"
)
def my_table():
    return (
        spark.read.table("source_table")
        .filter("status = 'active'")
        .select("id", "name", "value")
    )
```

### Table with Partitions
```python
@dp.materialized_view(
    name="partitioned_table",
    partition_cols=["date", "region"]
)
def partitioned_table():
    return spark.read.table("source").withColumn("date", F.current_date())
```

### Streaming Table
```python
@dp.table(name="streaming_table")
def streaming_table():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .load("/path/to/data")
    )
```

### View (Virtual Table)
```python
@dp.temporary_view(name="my_view")
def my_view():
    # Computed on-demand, not materialized
    return spark.read.table("base_table").filter("amount > 100")
```

## Data Quality Expectations

### Expect (Log Only)
```python
@dp.materialized_view(name="table_with_warnings")
@dp.expect("valid_amount", "amount >= 0")
@dp.expect("has_timestamp", "timestamp IS NOT NULL")
def table_with_warnings():
    return spark.read.table("source")
```

### Expect or Drop (Quarantine)
```python
@dp.materialized_view(name="table_with_quarantine")
@dp.expect_or_drop("valid_email", "email RLIKE '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$'")
@dp.expect_or_drop("positive_price", "price > 0")
def table_with_quarantine():
    return spark.read.table("source")
```

### Expect or Fail (Critical)
```python
@dp.materialized_view(name="critical_table")
@dp.expect_or_fail("mandatory_id", "id IS NOT NULL")
@dp.expect_or_fail("valid_status", "status IN ('active', 'pending', 'closed')")
def critical_table():
    return spark.read.table("source")
```

### Multiple Expectations
```python
@dp.materialized_view(name="fully_validated_table")
@dp.expect_all({
    "valid_id": "id IS NOT NULL",
    "has_name": "name IS NOT NULL",
    "recent_date": "date >= current_date() - interval 1 year"
})
@dp.expect_all_or_drop({
    "valid_email": "email LIKE '%@%.%'",
    "positive_amount": "amount > 0"
})
@dp.expect_all_or_fail({
    "mandatory_id": "id IS NOT NULL",
    "valid_type": "type IN ('A', 'B', 'C')"
})
def fully_validated_table():
    return spark.read.table("source")
```

## Common Transformations

### Joins
```python
@dp.materialized_view(name="customer_orders")
def customer_orders():
    customers = spark.read.table("customers")
    orders = spark.read.table("orders")
    
    return (
        customers
        .join(orders, "customer_id", "inner")
        .select(
            customers.customer_id,
            customers.name,
            orders.order_id,
            orders.amount
        )
    )
```

### Aggregations
```python
@dp.materialized_view(name="daily_summary")
def daily_summary():
    return (
        spark.read.table("transactions")
        .groupBy(F.to_date("timestamp").alias("date"))
        .agg(
            F.count("*").alias("transaction_count"),
            F.sum("amount").alias("total_amount"),
            F.avg("amount").alias("avg_amount")
        )
    )
```

### Window Functions
```python
@dp.materialized_view(name="ranked_products")
def ranked_products():
    from pyspark.sql.window import Window
    
    window = Window.partitionBy("category").orderBy(F.desc("sales"))
    
    return (
        spark.read.table("products")
        .withColumn("rank", F.row_number().over(window))
        .filter("rank <= 10")
    )
```

### Deduplication
```python
@dp.materialized_view(name="deduplicated_customers")
def deduplicated_customers():
    from pyspark.sql.window import Window
    
    window = Window.partitionBy("customer_id").orderBy(F.desc("updated_date"))
    
    return (
        spark.read.table("raw_customers")
        .withColumn("row_num", F.row_number().over(window))
        .filter("row_num = 1")
        .drop("row_num")
    )
```

## Reading Sources

### Read from DLT Table
```python
df = spark.read.table("table_name")
```

### Read from Streaming DLT Table
```python
df = spark.readStream.table("streaming_table_name")
```

### Read from External Path
```python
@dp.materialized_view(name="external_data")
def external_data():
    return (
        spark.read
        .format("delta")
        .load("/path/to/external/data")
    )
```

### Read CSV with Schema
```python
@dp.materialized_view(name="csv_import")
def csv_import():
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("/path/to/files/*.csv")
    )
```

## Table Properties

### Common Properties
```python
@dp.materialized_view(
    name="optimized_table",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
        "delta.deletedFileRetentionDuration": "interval 7 days"
    }
)
def optimized_table():
    return spark.read.table("source")
```

## Monitoring Queries

### Check Pipeline Status
```sql
-- View all pipeline events
SELECT * FROM event_log(current_database())
ORDER BY timestamp DESC
LIMIT 100;
```

### Data Quality Metrics
```sql
-- Check DQ violations
SELECT 
  details:flow_definition:output_dataset as table_name,
  details:flow_progress:metrics:num_output_rows as rows_processed,
  details:flow_progress:data_quality:dropped_records as rows_dropped,
  details:flow_progress:data_quality:expectations as expectations
FROM event_log(current_database())
WHERE event_type = 'flow_progress'
  AND details:flow_progress:data_quality IS NOT NULL
ORDER BY timestamp DESC;
```

### Failed Expectations
```sql
-- Find tables with DQ failures
SELECT 
  details:flow_definition:output_dataset as table_name,
  explode(from_json(details:flow_progress:data_quality:expectations, 
    'array<struct<name:string,passed_records:long,failed_records:long>>')) as expectation
FROM event_log(current_database())
WHERE event_type = 'flow_progress'
  AND details:flow_progress:data_quality:dropped_records > 0;
```

### Performance Metrics
```sql
-- Check processing times
SELECT 
  details:flow_definition:output_dataset as table_name,
  details:flow_progress:metrics:num_output_rows as output_rows,
  details:flow_progress:metrics:backlog_bytes as backlog_bytes,
  (timestamp - details:flow_progress:metrics:completion_time)/1000 as duration_seconds
FROM event_log(current_database())
WHERE event_type = 'flow_progress'
ORDER BY timestamp DESC;
```

## Common Scenarios

### Incremental Processing
```python
@dp.table(name="incremental_table")
def incremental_table():
    return (
        spark.readStream.table("source_stream")
        .filter(F.col("processed_date") > F.lit("2024-01-01"))
    )
```

### SCD Type 2 (History Tracking)
```python
@dp.materialized_view(name="customer_history")
def customer_history():
    return (
        spark.read.table("customers")
        .withColumn("valid_from", F.current_timestamp())
        .withColumn("valid_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
    )
```

### Conditional Logic
```python
@dp.materialized_view(name="categorized_orders")
def categorized_orders():
    return (
        spark.read.table("orders")
        .withColumn("size_category",
            F.when(F.col("amount") < 100, "small")
            .when(F.col("amount") < 1000, "medium")
            .otherwise("large")
        )
    )
```

### Data Enrichment
```python
@dp.materialized_view(name="enriched_transactions")
def enriched_transactions():
    transactions = spark.read.table("raw_transactions")
    customers = spark.read.table("customers")
    products = spark.read.table("products")
    
    return (
        transactions
        .join(customers, "customer_id", "left")
        .join(products, "product_id", "left")
        .select(
            transactions["*"],
            customers.customer_name,
            products.product_name,
            products.category
        )
    )
```

## Best Practices

### 1. Naming Conventions
- Bronze tables: `bronze_<source_name>`
- Silver tables: `silver_<entity_name>`
- Gold tables: `gold_<business_concept>`
- Views: `<name>_view`

### 2. Comments
```python
@dp.materialized_view(
    name="table_name",
    comment="Clear description of table purpose, SLA, and usage"
)
```

### 3. Partitioning
```python
# Partition by date for time-series data
partition_cols=["date"]

# Partition by multiple columns for better query performance
partition_cols=["year", "month", "region"]
```

### 4. Expectations
- Use `expect` for monitoring/alerts
- Use `expect_or_drop` for data quality enforcement
- Use `expect_or_fail` for critical business rules

### 5. Performance
```python
# Enable auto-optimization
table_properties={
    "pipelines.autoOptimize.managed": "true",
    "delta.autoOptimize.optimizeWrite": "true",
    "delta.autoOptimize.autoCompact": "true"
}

# Enable Photon in pipeline settings
# Use appropriate cluster sizes
```

## Troubleshooting

### Table Not Found
```python
# Ensure source table exists in pipeline
# Check table name spelling
# Verify table is defined before being read
```

### Expectation Failures
```sql
-- Check which expectations failed
SELECT * FROM event_log(current_database())
WHERE event_type = 'flow_progress'
  AND details:flow_progress:data_quality:dropped_records > 0;
```

### Performance Issues
```python
# Enable Photon
# Increase cluster size
# Check partition strategy
# Review join logic
```

### Schema Evolution
```python
# DLT handles schema evolution automatically
# Use mergeSchema option for external sources
spark.read.option("mergeSchema", "true")
```

## CLI Commands

### Create Pipeline
```bash
databricks pipelines create --settings config.json
```

### Start Pipeline
```bash
databricks pipelines start --pipeline-id <id>
```

### Full Refresh
```bash
databricks pipelines start --pipeline-id <id> --full-refresh
```

### Get Status
```bash
databricks pipelines get --pipeline-id <id>
```

### Stop Pipeline
```bash
databricks pipelines stop --pipeline-id <id>
```

### Delete Pipeline
```bash
databricks pipelines delete --pipeline-id <id>
```

---

**Quick Links:**
- [Full Documentation](DLT_CONVERSION_GUIDE.md)
- [Deployment Guide](DLT_DEPLOYMENT.md)
- [Databricks DLT Docs](https://docs.databricks.com/delta-live-tables/)
