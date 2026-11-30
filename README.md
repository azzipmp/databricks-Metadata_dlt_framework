# Metadata-Driven ETL Framework for Databricks

A comprehensive, production-ready ETL framework for Databricks that uses metadata-driven configuration to process data through Bronze, Silver, and Gold layers with built-in data quality validation.

## 🌟 Features

- **Metadata-Driven Architecture**: Configure tables, transformations, and DQ rules via JSON files
- **Multiple Source Formats**: Support for Delta, CSV, JSON, Parquet, and external tables
- **Medallion Architecture**: Bronze → Silver → Gold data pipeline
- **Data Quality Framework**: Configurable validation rules with quarantine capability
- **Schema Enforcement**: Automatic schema casting for CSV and JSON files
- **Scalable Design**: Parallel processing and optimized Spark operations
- **Comprehensive Logging**: Detailed execution tracking and metrics
- **Modular Structure**: Easy to extend and customize

## 📁 Project Structure

```
databricks-etl-framework/
├── config/
│   ├── pipeline_config.json          # Main pipeline configuration
│   └── metadata/
│       ├── table_config.json         # Table definitions and schemas
│       ├── dq_rules.json             # Data quality rules
│       └── transformation_config.json # Transformation logic
├── src/
│   ├── utils/
│   │   ├── config_reader.py          # Configuration parser
│   │   ├── logger.py                 # Logging utilities
│   │   └── base_transformation.py    # Base transformation class
│   ├── bronze/
│   │   └── bronze_layer.py           # Raw data ingestion
│   ├── silver/
│   │   └── silver_layer.py           # Data cleansing & validation
│   ├── gold/
│   │   └── gold_layer.py             # Business aggregations
│   ├── dq/
│   │   └── dq_engine.py              # Data quality engine
│   └── orchestrator.py               # Main pipeline orchestrator
└── notebooks/
    ├── 01_main_pipeline.py           # Full pipeline execution
    ├── 02_bronze_layer.py            # Bronze layer processing
    ├── 03_silver_layer.py            # Silver layer processing
    └── 04_gold_layer.py              # Gold layer processing
```

## 🚀 Quick Start

### 1. Setup Configuration

Upload the `config` folder to your Databricks workspace:

```
/Workspace/databricks-etl-framework/config/
```

### 2. Upload Source Code

Upload the `src` folder to your Databricks workspace:

```
/Workspace/databricks-etl-framework/src/
```

### 3. Import Notebooks

Import the notebooks from the `notebooks` folder to your Databricks workspace.

### 4. Run the Pipeline

Open and run the `01_main_pipeline` notebook. Use the widgets to configure:
- **Layers to Run**: bronze, silver, gold (comma-separated)
- **Tables**: Specific tables or leave empty for all
- **Log Level**: DEBUG, INFO, WARNING, ERROR

## 📊 Data Layers

### Bronze Layer
- **Purpose**: Raw data ingestion
- **Supported Formats**: Delta, CSV, JSON, Parquet, External Tables
- **Features**:
  - Metadata enrichment (timestamps, source info)
  - Partition support
  - Schema enforcement and casting (CSV/JSON)
  - Configurable read options per format
  - Delta Lake format for storage

### Silver Layer
- **Purpose**: Cleansed and validated data
- **Features**:
  - Data cleansing (trim, case conversion, type casting)
  - Deduplication
  - Data quality validation
  - Failed record quarantine
  - SCD Type 1 merges

### Gold Layer
- **Purpose**: Business-ready analytics
- **Features**:
  - Multi-table joins
  - Aggregations and metrics
  - Business logic transformations
  - Table optimization (OPTIMIZE, Z-ORDER)

## 🔍 Data Quality Rules

The framework supports multiple DQ rule types:

### Rule Types

1. **not_null**: Validates non-null values
   ```json
   {
     "rule_id": "not_null_customer_id",
     "rule_type": "not_null",
     "column": "customer_id",
     "severity": "critical",
     "action": "fail"
   }
   ```

2. **regex**: Pattern matching validation
   ```json
   {
     "rule_id": "valid_email_format",
     "rule_type": "regex",
     "column": "email",
     "pattern": "^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$",
     "severity": "high",
     "action": "quarantine"
   }
   ```

3. **range**: Numeric range validation
   ```json
   {
     "rule_id": "positive_amount",
     "rule_type": "range",
     "column": "total_amount",
     "min_value": 0,
     "max_value": null,
     "severity": "high",
     "action": "quarantine"
   }
   ```

4. **allowed_values**: Enumeration validation
   ```json
   {
     "rule_id": "valid_status",
     "rule_type": "allowed_values",
     "column": "order_status",
     "allowed_values": ["pending", "processing", "shipped", "delivered"],
     "severity": "medium",
     "action": "warn"
   }
   ```

### Severity Levels
- **critical**: Stops processing
- **high**: Quarantines records
- **medium**: Logs warnings
- **low**: Logs for monitoring

## ⚙️ Configuration

### Source Formats

The framework supports multiple source formats for data ingestion:

#### Delta Tables
```json
{
  "source_name": "customers",
  "source_type": "delta",
  "source_path": "/mnt/raw/customers",
  "read_options": {}
}
```

#### CSV Files
```json
{
  "source_name": "transactions",
  "source_type": "csv",
  "source_path": "/mnt/raw/transactions/*.csv",
  "schema": {
    "transaction_id": "string",
    "amount": "decimal(10,2)",
    "date": "date"
  },
  "read_options": {
    "header": "true",
    "delimiter": ",",
    "dateFormat": "yyyy-MM-dd",
    "nullValue": "NULL"
  }
}
```

#### JSON Files
```json
{
  "source_name": "events",
  "source_type": "json",
  "source_path": "/mnt/raw/events/*.json",
  "schema": {
    "event_id": "string",
    "timestamp": "timestamp",
    "user_id": "string"
  },
  "read_options": {
    "multiLine": "false",
    "mode": "PERMISSIVE",
    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSZZ"
  }
}
```

#### External Tables
```json
{
  "source_name": "inventory",
  "source_type": "external",
  "source_path": "external_db.inventory_table",
  "read_options": {}
}
```

**Note**: When using CSV or JSON sources, specify the `schema` field to ensure proper data type casting. The `read_options` field allows customization of format-specific parsing options.

### Adding a New Table

Edit `config/metadata/table_config.json`:

```json
{
  "source_name": "new_table",
  "source_type": "delta",
  "source_path": "/mnt/raw/new_table",
  "bronze_table": "bronze.new_table",
  "silver_table": "silver.new_table",
  "gold_tables": ["gold.new_table_metrics"],
  "primary_key": ["id"],
  "partition_columns": ["date"],
  "schema": {
    "id": "string",
    "name": "string",
    "value": "decimal(10,2)",
    "date": "date"
  },
  "dq_rules": ["not_null_id"],
  "enabled": true
}
```

### Adding Transformations

Edit `config/metadata/transformation_config.json`:

#### Silver Transformations
```json
{
  "name": "new_table_silver",
  "source_table": "bronze.new_table",
  "target_table": "silver.new_table",
  "transformation_type": "cleansing",
  "transformations": [
    {
      "type": "trim",
      "columns": ["name"]
    },
    {
      "type": "cast",
      "columns": {
        "value": "decimal(10,2)"
      }
    }
  ],
  "enabled": true
}
```

#### Gold Transformations
```json
{
  "name": "new_table_summary",
  "source_tables": ["silver.new_table"],
  "target_table": "gold.new_table_summary",
  "transformation_type": "aggregation",
  "aggregations": [
    {
      "column": "id",
      "function": "count",
      "alias": "total_records"
    },
    {
      "column": "value",
      "function": "sum",
      "alias": "total_value"
    }
  ],
  "group_by": ["date"],
  "enabled": true
}
```

## 🔧 Advanced Usage

### Running Specific Layers

```python
from orchestrator import ETLOrchestrator

orchestrator = ETLOrchestrator(config_path, spark)

# Run only bronze layer
orchestrator.run_bronze_layer(table_names=["customers", "orders"])

# Run only silver layer
orchestrator.run_silver_layer(table_names=["customers"])

# Run only gold layer
orchestrator.run_gold_layer(transformation_names=["customer_summary"])
```

### Custom Transformations

Extend `BaseTransformation` class:

```python
from utils.base_transformation import BaseTransformation

class CustomTransformation(BaseTransformation):
    def transform(self, table_config):
        df = self.read_table(table_config['source_table'])
        
        # Your custom logic here
        df = df.withColumn("custom_column", ...)
        
        return df
```

## 📈 Monitoring

### DQ Metrics Table
Query `audit.dq_metrics` to monitor data quality:

```sql
SELECT 
    table_name,
    execution_timestamp,
    total_records,
    passed_records,
    failed_records,
    pass_rate
FROM audit.dq_metrics
ORDER BY execution_timestamp DESC
```

### Pipeline Logs
All execution details are logged with:
- Timestamps
- Row counts
- Durations
- Error messages

## 🔐 Best Practices

1. **Configuration Management**: Version control your config files
2. **Testing**: Test transformations on sample data first
3. **Monitoring**: Set up alerts on DQ metrics
4. **Incremental Loads**: Use partition columns for efficient processing
5. **Optimization**: Run OPTIMIZE on large tables regularly

## 🤝 Contributing

To extend the framework:

1. Add new transformation types in layer files
2. Create custom DQ rule types in `dq_engine.py`
3. Add utility functions in `utils/` directory
4. Update configuration schemas as needed

## 📝 Example Workflow

1. **Raw data arrives** → `/mnt/raw/`
2. **Bronze layer** ingests with metadata
3. **Silver layer** cleanses and validates
4. **Failed records** → quarantine
5. **Gold layer** creates business views
6. **Users** query gold tables for analytics

## 🛠️ Troubleshooting

### Common Issues

**Issue**: Table not found
- **Solution**: Ensure databases are created with `create_databases()`

**Issue**: DQ metrics not saved
- **Solution**: Create `audit` database and check `dq_metrics_table` config

**Issue**: Performance slow
- **Solution**: Check partition strategy and enable auto-optimize

## 📚 Additional Resources

- [Delta Lake Documentation](https://docs.delta.io/)
- [Databricks Best Practices](https://docs.databricks.com/best-practices.html)
- [Medallion Architecture](https://www.databricks.com/glossary/medallion-architecture)

## 📄 License

This framework is provided as-is for use in Databricks environments.

---

**Built with ❤️ for Data Engineers**
