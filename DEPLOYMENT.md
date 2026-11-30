# Deployment Guide

## Prerequisites

- Databricks workspace (AWS, Azure, or GCP)
- Cluster with Databricks Runtime 11.3+ (includes Delta Lake)
- DBFS or cloud storage mount points configured
- Appropriate permissions for database and table creation

## Step 1: Upload Files to Databricks Workspace

### Option A: Using Databricks UI

1. Navigate to your Databricks workspace
2. Go to **Workspace** → **Users** → your username
3. Click **Create** → **Folder** → Name it `databricks-etl-framework`
4. Upload all folders and files maintaining the structure:

```
/Workspace/Users/<your-email>/databricks-etl-framework/
├── config/
│   ├── pipeline_config.json
│   └── metadata/
│       ├── table_config.json
│       ├── dq_rules.json
│       └── transformation_config.json
├── src/
│   ├── __init__.py
│   ├── orchestrator.py
│   ├── utils/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── dq/
└── notebooks/
    ├── 01_main_pipeline.py
    ├── 02_bronze_layer.py
    ├── 03_silver_layer.py
    └── 04_gold_layer.py
```

### Option B: Using Databricks CLI

```bash
# Install Databricks CLI
pip install databricks-cli

# Configure authentication
databricks configure --token

# Upload files
databricks workspace import_dir \
  ./databricks-etl-framework \
  /Workspace/Users/<your-email>/databricks-etl-framework \
  --overwrite
```

### Option C: Using Databricks Repos (Recommended)

```bash
# Initialize git repository
cd databricks-etl-framework
git init
git add .
git commit -m "Initial commit"

# Push to GitHub/Azure DevOps/GitLab
git remote add origin <your-repo-url>
git push -u origin main

# In Databricks: Repos → Add Repo → Enter repository URL
```

## Step 2: Configure Storage Paths

Edit `config/pipeline_config.json`:

```json
{
  "storage": {
    "bronze_path": "/mnt/datalake/bronze",
    "silver_path": "/mnt/datalake/silver",
    "gold_path": "/mnt/datalake/gold",
    "checkpoint_path": "/mnt/datalake/checkpoints",
    "dq_quarantine_path": "/mnt/datalake/quarantine",
    "audit_log_path": "/mnt/datalake/audit_logs"
  }
}
```

Update paths according to your mount points or DBFS locations.

## Step 3: Configure Source Data Paths

Edit `config/metadata/table_config.json` for each table:

```json
{
  "source_name": "customers",
  "source_path": "/mnt/raw/customers",  // Update this
  "source_type": "delta"  // or "parquet", "csv", "json"
}
```

## Step 4: Create Cluster Configuration

### Recommended Cluster Settings

**Cluster Mode**: Standard or High Concurrency

**Databricks Runtime**: 11.3 LTS or higher

**Worker Type**: 
- Dev/Test: i3.xlarge (AWS) or Standard_D3_v2 (Azure)
- Production: i3.2xlarge (AWS) or Standard_D4_v2 (Azure)

**Autoscaling**: 2-8 workers

**Cluster Configuration**:
```json
{
  "spark_conf": {
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.databricks.delta.optimizeWrite.enabled": "true",
    "spark.databricks.delta.autoCompact.enabled": "true"
  }
}
```

## Step 5: Create Databases

Run this in a notebook:

```python
%sql
CREATE DATABASE IF NOT EXISTS bronze;
CREATE DATABASE IF NOT EXISTS silver;
CREATE DATABASE IF NOT EXISTS gold;
CREATE DATABASE IF NOT EXISTS audit;
```

## Step 6: Set Up Sample Data (Optional)

Create sample data for testing:

```python
# Create sample customers data
from pyspark.sql import Row
from datetime import datetime

customers = [
    Row(customer_id="C001", first_name="John", last_name="Doe", 
        email="john@example.com", phone="555-1234", 
        city="New York", state="NY", country="USA",
        created_date=datetime.now(), updated_date=datetime.now()),
    Row(customer_id="C002", first_name="Jane", last_name="Smith",
        email="jane@example.com", phone="555-5678",
        city="Los Angeles", state="CA", country="USA",
        created_date=datetime.now(), updated_date=datetime.now())
]

df = spark.createDataFrame(customers)
df.write.format("delta").mode("overwrite").save("/mnt/raw/customers")
```

## Step 7: Test the Pipeline

### Test Individual Components

1. **Test Bronze Layer**:
   - Open `notebooks/02_bronze_layer.py`
   - Select table: `customers`
   - Run all cells

2. **Test Silver Layer**:
   - Open `notebooks/03_silver_layer.py`
   - Select table: `customers`
   - Run all cells
   - Verify DQ metrics

3. **Test Gold Layer**:
   - Open `notebooks/04_gold_layer.py`
   - Select transformation: `customer_summary`
   - Run all cells

### Test Full Pipeline

1. Open `notebooks/01_main_pipeline.py`
2. Set widgets:
   - Layers: `bronze,silver,gold`
   - Tables: (leave empty for all)
   - Log Level: `INFO`
3. Run all cells
4. Verify results in each database

## Step 8: Create Databricks Workflow

### Using UI

1. Go to **Workflows** → **Create Job**
2. Add tasks:
   - **Task 1**: Bronze Layer (notebook: `02_bronze_layer.py`)
   - **Task 2**: Silver Layer (depends on Task 1)
   - **Task 3**: Gold Layer (depends on Task 2)
3. Configure schedule (e.g., daily at 2 AM)
4. Set email alerts for failures

### Using JSON Configuration

```json
{
  "name": "Daily ETL Pipeline",
  "schedule": {
    "quartz_cron_expression": "0 0 2 * * ?",
    "timezone_id": "UTC"
  },
  "email_notifications": {
    "on_failure": ["data-team@example.com"]
  },
  "tasks": [
    {
      "task_key": "run_full_pipeline",
      "notebook_task": {
        "notebook_path": "/Workspace/Users/<your-email>/databricks-etl-framework/notebooks/01_main_pipeline",
        "base_parameters": {
          "layers": "bronze,silver,gold",
          "tables": "",
          "log_level": "INFO"
        }
      },
      "existing_cluster_id": "<your-cluster-id>"
    }
  ]
}
```

## Step 9: Set Up Monitoring

### Create Monitoring Dashboard

```sql
-- DQ Monitoring Query
CREATE OR REPLACE VIEW audit.dq_monitoring AS
SELECT 
    table_name,
    DATE(execution_timestamp) as execution_date,
    AVG(pass_rate) as avg_pass_rate,
    SUM(failed_records) as total_failures,
    COUNT(*) as execution_count
FROM audit.dq_metrics
GROUP BY table_name, DATE(execution_timestamp)
ORDER BY execution_date DESC;
```

### Create Alerts

1. Go to **SQL** → **Alerts**
2. Create alert for low DQ pass rate:

```sql
SELECT 
    table_name,
    pass_rate,
    failed_records
FROM audit.dq_metrics
WHERE execution_timestamp >= current_timestamp() - INTERVAL 1 HOUR
    AND pass_rate < 95.0
```

## Step 10: Production Checklist

- [ ] All configuration paths updated for production
- [ ] Databases created (bronze, silver, gold, audit)
- [ ] Storage locations accessible with proper permissions
- [ ] Sample run completed successfully
- [ ] Databricks workflow created and scheduled
- [ ] Email alerts configured
- [ ] Monitoring dashboard created
- [ ] DQ thresholds validated
- [ ] Error handling tested
- [ ] Documentation reviewed with team
- [ ] Backup and recovery plan in place

## Troubleshooting

### Issue: "Table not found" error
**Solution**: Run database creation SQL commands

### Issue: "Path does not exist"
**Solution**: Verify mount points and update config files

### Issue: Import errors in notebooks
**Solution**: Ensure all files uploaded with correct structure

### Issue: DQ metrics not saved
**Solution**: Create `audit` database and verify permissions

### Issue: Performance issues
**Solution**: 
- Enable auto-optimization in cluster config
- Check partition strategy
- Increase cluster size

## Maintenance

### Daily
- Monitor workflow execution
- Check DQ metrics dashboard
- Review failed records in quarantine

### Weekly
- Run OPTIMIZE on large tables
- Review and tune performance
- Check storage usage

### Monthly
- Run VACUUM on Delta tables (retain 7 days)
- Review and update DQ rules
- Update documentation

## Support and Contacts

For issues or questions:
- Check [README.md](README.md) for framework documentation
- Review [EXAMPLES.md](EXAMPLES.md) for usage examples
- Contact: data-engineering-team@example.com
