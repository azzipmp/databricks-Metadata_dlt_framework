# Lakeflow Pipelines Deployment Guide

## Overview

This document provides instructions for deploying and managing the Spark Declarative Pipelines implementation using the `pyspark.pipelines` API.

## Prerequisites

- Databricks workspace with Lakeflow Pipelines enabled
- Unity Catalog enabled (for catalog mode)
- Appropriate permissions to create and manage DLT pipelines
- Source data available at configured paths

## Deployment Options

### Option 1: Deploy via Databricks UI

1. **Navigate to Lakeflow Pipelines**
   - In Databricks workspace, go to "Workflows" → "Pipelines"
   - Click "Create Pipeline"

2. **Configure Pipeline Settings**
   - **Pipeline Name**: `metadata_driven_etl_dlt`
   - **Product Edition**: Advanced (for enhanced features)
   - **Pipeline Mode**: Triggered (or Continuous for streaming)
   - **Source Code**: Add the main notebook path:
     ```
     /Workspace/databricks-etl-framework/notebooks/01_dlt_pipeline.py
     ```

3. **Configure Storage**
   - **Target Database/Catalog**: `main.dlt_metadata_etl`
   - **Storage Location**: `/mnt/datalake/dlt/metadata_etl`

4. **Cluster Configuration**
   - Enable **Photon** for accelerated processing
   - Select appropriate cluster size (2-4 workers recommended for dev)
   - Enable **Auto Scaling** (min: 1, max: 4 workers)

5. **Advanced Settings**
   - **Configuration Parameters**:
     ```json
     {
       "pipelines.applyChangesPreviewEnabled": "true",
       "spark.sql.adaptive.enabled": "true",
       "spark.databricks.delta.optimizeWrite.enabled": "true"
     }
     ```
   - **Notifications**: Add email addresses for alerts

6. **Save and Start**
   - Click "Create" to save the pipeline
   - Click "Start" to begin execution

### Option 2: Deploy via Databricks CLI

1. **Install Databricks CLI**
   ```bash
   pip install databricks-cli
   ```

2. **Configure Authentication**
   ```bash
   databricks configure --token
   ```
   Enter your workspace URL and personal access token.

3. **Create Pipeline from JSON**
   ```bash
   databricks pipelines create --settings config/dlt_pipeline_definition.json
   ```

4. **Start Pipeline**
   ```bash
   databricks pipelines start --pipeline-id <pipeline-id>
   ```

### Option 3: Deploy via REST API

1. **Create Pipeline**
   ```bash
   curl -X POST \
     https://<databricks-instance>/api/2.0/pipelines \
     -H "Authorization: Bearer <token>" \
     -H "Content-Type: application/json" \
     -d @config/dlt_pipeline_definition.json
   ```

2. **Start Pipeline Update**
   ```bash
   curl -X POST \
     https://<databricks-instance>/api/2.0/pipelines/<pipeline-id>/updates \
     -H "Authorization: Bearer <token>" \
     -H "Content-Type: application/json" \
     -d '{"full_refresh": false}'
   ```

## Pipeline Structure

### Bronze Layer Tables
- `bronze_customers` - Raw customer data
- `bronze_orders` - Raw orders data
- `bronze_products` - Raw product catalog
- `bronze_transactions` - Raw transaction data (CSV)

### Silver Layer Tables (with DQ Expectations)
- `silver_customers` - Cleansed customers with email validation
- `silver_orders` - Validated orders with amount checks
- `silver_products` - Cleansed products with price validation
- `silver_transactions` - Validated transactions

### Gold Layer Tables/Views
- `gold_customer_summary` - Customer aggregations
- `gold_daily_sales` - Daily sales metrics
- `gold_product_performance` - Product sales analytics
- `gold_customer_orders_view` - Enriched customer orders (view)
- `gold_monthly_revenue` - Monthly revenue trends

## Data Quality Expectations

The pipeline implements three types of declarative pipeline expectations:

### 1. `@dp.expect()` - Log only
- Violations are logged but records pass through
- Used for: Warning-level checks, data profiling

### 2. `@dp.expect_or_drop()` - Quarantine invalid records
- Failing records are dropped from the dataset
- Used for: High-severity issues, data integrity
- Records tracked in DLT event log

### 3. `@dp.expect_or_fail()` - Fail pipeline
- Pipeline stops if any records fail
- Used for: Critical business rules, mandatory fields

## Monitoring and Observability

### View Pipeline Status
```python
# Via Databricks UI
# Navigate to: Workflows → Pipelines → [Your Pipeline]
```

### Query DLT Event Log
```sql
-- View pipeline execution events
SELECT * FROM event_log('<pipeline_id>')
WHERE event_type = 'flow_progress'
ORDER BY timestamp DESC;

-- Check data quality metrics
SELECT 
  details:flow_progress:metrics:num_output_rows as output_rows,
  details:flow_progress:data_quality:dropped_records as dropped_records,
  details:flow_progress:data_quality:expectations
FROM event_log('<pipeline_id>')
WHERE event_type = 'flow_progress'
  AND details:flow_progress:data_quality IS NOT NULL;
```

### Access Quarantined Records
```sql
-- Records that failed expect_or_drop rules are automatically tracked
SELECT * FROM event_log('<pipeline_id>')
WHERE event_type = 'flow_progress'
  AND details:flow_progress:data_quality:dropped_records > 0;
```

## Pipeline Operations

### Full Refresh
Forces complete reprocessing of all data:
```bash
databricks pipelines start --pipeline-id <pipeline-id> --full-refresh
```

### Incremental Update
Processes only new/changed data:
```bash
databricks pipelines start --pipeline-id <pipeline-id>
```

### Stop Pipeline
```bash
databricks pipelines stop --pipeline-id <pipeline-id>
```

### Delete Pipeline
```bash
databricks pipelines delete --pipeline-id <pipeline-id>
```

## Configuration Management

### Update Configuration
1. Modify configuration files in `/config/`
2. Update pipeline settings via UI or API
3. Restart pipeline to apply changes

### Environment-Specific Settings
Create separate configuration files for each environment:
- `pipeline_config.dev.json`
- `pipeline_config.staging.json`
- `pipeline_config.prod.json`

## Performance Optimization

### Enable Photon
Set `photon: true` in pipeline configuration for 2-3x performance improvement.

### Auto Optimization
Tables automatically configured with:
- `delta.autoOptimize.optimizeWrite` - Optimized file sizes
- `delta.autoOptimize.autoCompact` - Automatic compaction
- `pipelines.autoOptimize.managed` - DLT-managed optimization

### Partition Strategy
Bronze/Silver tables partitioned by date for efficient querying:
- `bronze_orders` - partitioned by `order_date`
- `silver_customers` - partitioned by `ingestion_date`
- `gold_daily_sales` - partitioned by `order_date`

## Troubleshooting

### Common Issues

1. **Import Path Errors**
   - Ensure `/Workspace/databricks-etl-framework/src` is accessible
   - Check notebook paths in libraries configuration

2. **Table Not Found**
   - Verify bronze tables exist before running silver layer
   - Check target database/catalog configuration

3. **Data Quality Failures**
   - Review DLT event log for specific rule violations
   - Adjust expectations or fix source data

4. **Performance Issues**
   - Enable Photon if not already active
   - Increase cluster size or enable auto-scaling
   - Review partition strategy

### Debug Mode
Enable development mode for detailed logging:
```json
{
  "development": true,
  "configuration": {
    "spark.databricks.delta.schema.autoMerge.enabled": "true"
  }
}
```

## Migration from Original Framework

### Key Differences

| Aspect | Original Framework | DLT Framework |
|--------|-------------------|---------------|
| Execution | Manual orchestrator | Automatic dependency resolution |
| Data Quality | Custom DQ engine | Built-in expectations |
| Monitoring | Custom metrics | Integrated event log |
| Retries | Manual retry logic | Automatic retries |
| Lineage | Manual tracking | Automatic lineage |

### Migration Steps

1. **Keep Original Code**: Original framework remains in codebase
2. **Parallel Execution**: Run both pipelines side-by-side initially
3. **Validate Output**: Compare outputs between frameworks
4. **Cutover**: Switch to DLT pipeline after validation

## Support and Resources

- [Lakeflow Pipelines Documentation](https://docs.databricks.com/aws/en/ldp/)
- [Pipeline Python API Reference](https://docs.databricks.com/aws/en/ldp/developer/python-ref)
- [Pipeline Expectations](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-expectations)
- Internal Wiki: [DLT Best Practices](#)

## Next Steps

1. Deploy the DLT pipeline using one of the methods above
2. Monitor initial execution and review data quality metrics
3. Adjust expectations and configurations as needed
4. Set up production deployment with appropriate compute resources
5. Configure automated scheduling and alerting
