# Spark Declarative Pipelines Framework

## Overview

The framework's pipeline code uses the **Spark Declarative Pipelines Python API** (`from pyspark import pipelines as dp`). On Databricks, these pipelines are managed as Lakeflow Pipelines. Existing DLT-named files and helper methods remain for compatibility, but no longer import or call the legacy `dlt` module.

## What Changed?

### Architecture Comparison

#### Before (Traditional Framework)
```
Orchestrator → Bronze Layer → Silver Layer → Gold Layer
     ↓              ↓              ↓             ↓
Manual DQ      Manual Retry   Custom Metrics   Manual Optimization
```

#### After (Declarative Pipeline)
```
Lakeflow Pipeline → @dp.materialized_view(bronze) → @dp.materialized_view(silver) → @dp.materialized_view(gold)
                                          ↓
                                @dp.expect() - Built-in DQ
                                Automatic Dependency Resolution
                                Integrated Monitoring & Lineage
```

### Key Improvements

1. **Declarative Syntax**
   - Tables defined with `@dp.materialized_view()` decorators
   - Automatic dependency resolution
   - No manual orchestration needed

2. **Built-in Data Quality**
   - `@dp.expect()` - Log violations
   - `@dp.expect_or_drop()` - Quarantine bad records
   - `@dp.expect_or_fail()` - Fail on critical issues

3. **Automatic Features**
   - Lineage tracking
   - Performance optimization
   - Retry logic
   - Checkpointing
   - Schema evolution

4. **Unified Monitoring**
   - Single pipeline event log
   - Built-in metrics dashboard
   - Data quality visualization

## File Structure

### Original Files (Preserved)
```
src/
├── orchestrator.py          # Original orchestrator (kept for reference)
├── bronze/bronze_layer.py   # Updated with DLT methods
├── silver/silver_layer.py   # Updated with DLT methods
├── gold/gold_layer.py       # Updated with DLT methods
└── dq/dq_engine.py         # Updated with DLT expectations generator

notebooks/
├── 01_main_pipeline.py      # Original orchestrator notebook (preserved)
├── 02_bronze_layer.py       # Original bronze notebook (preserved)
├── 03_silver_layer.py       # Original silver notebook (preserved)
└── 04_gold_layer.py         # Original gold notebook (preserved)
```

### New DLT Files
```
notebooks/
├── 01_dlt_pipeline.py       # NEW: Main DLT pipeline (declarative)
├── 02_dlt_bronze_layer.py   # NEW: DLT bronze definitions
├── 03_dlt_silver_layer.py   # NEW: DLT silver definitions
└── 04_dlt_gold_layer.py     # NEW: DLT gold definitions

config/
├── pipeline_config.json     # UPDATED: Added DLT settings
└── dlt_pipeline_definition.json  # NEW: DLT deployment config

DLT_DEPLOYMENT.md            # NEW: Deployment guide
DLT_CONVERSION_GUIDE.md      # NEW: This file
```

## Code Changes

### 1. Bronze Layer Conversion

**Before:**
```python
class BronzeTransformation(BaseTransformation):
    def execute(self, table_config):
        df = self.read_source(...)
        df = self.transform(df)
        df.write.format("delta").save(...)
```

**After:**
```python
class BronzeTransformation(BaseTransformation):
    def create_dlt_bronze_table(self, table_config):
        @dp.materialized_view(
            name="bronze_customers",
            partition_cols=["ingestion_date"]
        )
        def bronze_customers():
            return self.transform(table_config)
```

### 2. Silver Layer with Data Quality

**Before:**
```python
# Manual DQ validation
df, metrics = self.dq_engine.validate_dataframe(df, table_config)
if metrics['failed_records'] > 0:
    quarantine_records(df)
```

**After:**
```python
@dp.materialized_view(name="silver_customers")
@dp.expect_or_fail("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_drop("valid_email", "email LIKE '%@%.%'")
def silver_customers():
    return spark.read.table("bronze_customers")
```

### 3. Gold Layer Joins

**Before:**
```python
customers = spark.read.table("silver.customers")
orders = spark.read.table("silver.orders")
result = customers.join(orders, "customer_id")
```

**After:**
```python
@dp.materialized_view(name="gold_customer_summary")
def gold_customer_summary():
    customers = spark.read.table("silver_customers")
    orders = spark.read.table("silver_orders")
    return customers.join(orders, "customer_id")
```

### 4. Data Quality Rules Conversion

The DQ engine now generates DLT expectations:

```python
# NEW method in dq_engine.py
def generate_dlt_expectations(self, dq_rules):
    expectations = {
        "expect": {},           # Log only
        "expect_or_drop": {},   # Quarantine
        "expect_or_fail": {}    # Fail pipeline
    }
    
    for rule in dq_rules:
        expr = self._generate_expectation_expression(rule)
        if rule['severity'] == 'critical':
            expectations['expect_or_fail'][rule['rule_id']] = expr
        elif rule['action'] == 'quarantine':
            expectations['expect_or_drop'][rule['rule_id']] = expr
        else:
            expectations['expect'][rule['rule_id']] = expr
    
    return expectations
```

## Usage Examples

### Running the Declarative Pipeline

#### Via Databricks UI
1. Navigate to: **Workflows → Delta Live Tables**
2. Find pipeline: `metadata_driven_etl_dlt`
3. Click **Start** for incremental update
4. Click **Start with Full Refresh** to reprocess all data

#### Via CLI
```bash
# Start pipeline
databricks pipelines start --pipeline-id <pipeline-id>

# Full refresh
databricks pipelines start --pipeline-id <pipeline-id> --full-refresh

# Check status
databricks pipelines get --pipeline-id <pipeline-id>
```

#### Via API
```bash
curl -X POST \
  https://<databricks-instance>/api/2.0/pipelines/<pipeline-id>/updates \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{"full_refresh": false}'
```

### Querying DLT Tables

```sql
-- Query bronze tables
SELECT * FROM dlt_metadata_etl.bronze_customers LIMIT 10;

-- Query silver tables with DQ status
SELECT * FROM dlt_metadata_etl.silver_orders 
WHERE order_date >= current_date() - 7;

-- Query gold aggregations
SELECT * FROM dlt_metadata_etl.gold_daily_sales
ORDER BY order_date DESC;
```

### Monitoring Data Quality

```sql
-- View DQ metrics from event log
SELECT 
  details:flow_definition:output_dataset as table_name,
  details:flow_progress:metrics:num_output_rows as output_rows,
  details:flow_progress:data_quality:dropped_records as dropped_records,
  details:flow_progress:data_quality:expectations
FROM event_log(current_database())
WHERE event_type = 'flow_progress'
  AND details:flow_progress:data_quality IS NOT NULL
ORDER BY timestamp DESC;
```

## Configuration Changes

### DLT-Specific Settings Added

```json
{
  "dlt": {
    "target": "dlt_metadata_etl",
    "catalog": "main",
    "edition": "advanced",
    "continuous": false,
    "development": true,
    "photon": true,
    "enable_streaming_tables": true
  }
}
```

### Pipeline Definition for Deployment

See `config/dlt_pipeline_definition.json` for complete settings including:
- Cluster configuration
- Storage locations
- Notification settings
- Spark configurations

## Benefits of DLT Conversion

### 1. Simplified Development
- **No orchestration code** - DLT handles execution order
- **Less boilerplate** - Declarative syntax reduces code by ~40%
- **Automatic retries** - Built-in error handling

### 2. Enhanced Data Quality
- **Native expectations** - No custom DQ framework needed
- **Automatic quarantine** - Bad records isolated automatically
- **Violation tracking** - All issues logged in event log

### 3. Better Observability
- **Unified monitoring** - Single dashboard for all metrics
- **Automatic lineage** - Visual dependency graph
- **Event log** - Complete audit trail

### 4. Performance Improvements
- **Photon acceleration** - 2-3x faster processing
- **Auto-optimization** - Managed compaction and optimization
- **Smart caching** - Reduced redundant processing

### 5. Production Ready
- **SLA monitoring** - Built-in alerting
- **Cost tracking** - Detailed usage metrics
- **Scalability** - Auto-scaling clusters

## Migration Guide

### For Development

1. **Test DLT Pipeline First**
   ```bash
   # Start in development mode
   databricks pipelines start --pipeline-id <dev-pipeline-id>
   ```

2. **Validate Results**
   ```sql
   -- Compare row counts
   SELECT 'original' as source, COUNT(*) FROM silver.customers
   UNION ALL
   SELECT 'dlt' as source, COUNT(*) FROM dlt_metadata_etl.silver_customers;
   ```

3. **Check Data Quality**
   ```sql
   -- Review DQ metrics
   SELECT * FROM event_log(current_database())
   WHERE event_type = 'flow_progress';
   ```

### For Production

1. **Deploy Production Pipeline**
   ```bash
   # Update pipeline settings for production
   databricks pipelines create --settings config/dlt_pipeline_definition.prod.json
   ```

2. **Configure Scheduling**
   - Set up automated triggers
   - Configure alert recipients
   - Enable continuous mode if needed

3. **Monitor Cutover**
   - Run both pipelines in parallel initially
   - Compare outputs and performance
   - Gradually shift downstream consumers

## Backward Compatibility

The original framework is **fully preserved** and can still be used:

```python
# Original orchestrator still works
from orchestrator import ETLOrchestrator

orchestrator = ETLOrchestrator(CONFIG_PATH, spark)
orchestrator.run_full_pipeline(layers=['bronze', 'silver', 'gold'])
```

## Troubleshooting

### Common Issues

1. **"Table not found" errors**
   - Ensure bronze tables complete before silver runs
   - DLT handles this automatically via dependency graph

2. **Import path errors**
   - Verify src folder path in notebook: `/Workspace/databricks-etl-framework/src`
   - Check PYTHONPATH configuration

3. **Expectation failures**
   - Review DQ rules in `config/metadata/dq_rules.json`
   - Adjust severity levels if needed
   - Check source data quality

4. **Performance issues**
   - Enable Photon if not active
   - Increase cluster size
   - Check partition strategy

## Additional Resources

- **DLT_DEPLOYMENT.md** - Complete deployment guide
- **TESTING.md** - Testing strategies (updated for DLT)
- **Databricks DLT Docs** - https://docs.databricks.com/delta-live-tables/

## Support

For questions or issues with the DLT conversion:
1. Check DLT event log for error details
2. Review DLT_DEPLOYMENT.md for configuration help
3. Contact the data engineering team

---

**Version**: 2.0.0 (DLT)  
**Last Updated**: March 2026  
**Framework**: Metadata-Driven ETL with Delta Live Tables
