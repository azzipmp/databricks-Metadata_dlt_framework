# Quick Reference: CSV, JSON, and External Table Ingestion

## Configuration Templates

### CSV Source
```json
{
  "source_name": "your_table_name",
  "source_type": "csv",
  "source_path": "/mnt/raw/your_data/*.csv",
  "bronze_table": "bronze.your_table_name",
  "silver_table": "silver.your_table_name",
  "gold_tables": ["gold.your_aggregated_table"],
  "primary_key": ["id_column"],
  "partition_columns": ["date_column"],
  "schema": {
    "id_column": "string",
    "text_column": "string",
    "number_column": "int",
    "decimal_column": "decimal(10,2)",
    "date_column": "date",
    "timestamp_column": "timestamp"
  },
  "read_options": {
    "header": "true",
    "inferSchema": "false",
    "delimiter": ",",
    "quote": "\"",
    "escape": "\\",
    "nullValue": "NULL",
    "dateFormat": "yyyy-MM-dd",
    "timestampFormat": "yyyy-MM-dd HH:mm:ss",
    "encoding": "UTF-8",
    "mode": "PERMISSIVE"
  },
  "dq_rules": ["your_dq_rules"],
  "enabled": true
}
```

### JSON Source
```json
{
  "source_name": "your_table_name",
  "source_type": "json",
  "source_path": "/mnt/raw/your_data/*.json",
  "bronze_table": "bronze.your_table_name",
  "silver_table": "silver.your_table_name",
  "gold_tables": ["gold.your_aggregated_table"],
  "primary_key": ["id_column"],
  "partition_columns": ["date_column"],
  "schema": {
    "id_column": "string",
    "text_column": "string",
    "number_column": "int",
    "nested_column": "struct<field1:string,field2:int>",
    "array_column": "array<string>",
    "timestamp_column": "timestamp"
  },
  "read_options": {
    "multiLine": "false",
    "mode": "PERMISSIVE",
    "columnNameOfCorruptRecord": "_corrupt_record",
    "dateFormat": "yyyy-MM-dd",
    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSZZ",
    "primitivesAsString": "false",
    "allowComments": "false"
  },
  "dq_rules": ["your_dq_rules"],
  "enabled": true
}
```

### External Table Source
```json
{
  "source_name": "your_table_name",
  "source_type": "external",
  "source_path": "database_name.table_name",
  "bronze_table": "bronze.your_table_name",
  "silver_table": "silver.your_table_name",
  "gold_tables": ["gold.your_aggregated_table"],
  "primary_key": ["id_column"],
  "partition_columns": ["date_column"],
  "schema": {
    "id_column": "string",
    "text_column": "string",
    "number_column": "int"
  },
  "read_options": {},
  "dq_rules": ["your_dq_rules"],
  "enabled": true
}
```

## Common Data Types

| Type | Example |
|------|---------|
| String | `"string"` |
| Integer | `"int"` or `"integer"` |
| Long | `"long"` or `"bigint"` |
| Decimal | `"decimal(10,2)"` |
| Double | `"double"` |
| Float | `"float"` |
| Boolean | `"boolean"` |
| Date | `"date"` |
| Timestamp | `"timestamp"` |
| Array | `"array<string>"` |
| Struct | `"struct<field1:string,field2:int>"` |
| Map | `"map<string,int>"` |

## CSV Read Options

| Option | Values | Default | Description |
|--------|--------|---------|-------------|
| header | true/false | true | First line is header |
| inferSchema | true/false | true | Auto-detect data types |
| delimiter | any char | , | Field separator |
| quote | any char | " | Quote character |
| escape | any char | \ | Escape character |
| nullValue | string | NULL | Null value representation |
| dateFormat | pattern | yyyy-MM-dd | Date parsing format |
| timestampFormat | pattern | yyyy-MM-dd HH:mm:ss | Timestamp format |
| encoding | UTF-8, etc | UTF-8 | File encoding |
| mode | PERMISSIVE/DROPMALFORMED/FAILFAST | PERMISSIVE | Parse mode |
| ignoreLeadingWhiteSpace | true/false | true | Trim leading spaces |
| ignoreTrailingWhiteSpace | true/false | true | Trim trailing spaces |

## JSON Read Options

| Option | Values | Default | Description |
|--------|--------|---------|-------------|
| multiLine | true/false | false | JSON spans multiple lines |
| mode | PERMISSIVE/DROPMALFORMED/FAILFAST | PERMISSIVE | Parse mode |
| columnNameOfCorruptRecord | string | _corrupt_record | Column for bad records |
| dateFormat | pattern | yyyy-MM-dd | Date parsing format |
| timestampFormat | pattern | yyyy-MM-dd'T'HH:mm:ss | Timestamp format |
| primitivesAsString | true/false | false | Infer all as strings |
| allowComments | true/false | false | Allow // and /* */ |
| allowUnquotedFieldNames | true/false | false | Allow unquoted fields |

## Parse Modes

- **PERMISSIVE** (default): Sets corrupt records to null and continues
- **DROPMALFORMED**: Drops corrupt records and continues
- **FAILFAST**: Throws exception on first corrupt record

## Date/Timestamp Format Patterns

Common patterns (Java SimpleDateFormat):
- `yyyy-MM-dd` → 2024-03-10
- `yyyy/MM/dd` → 2024/03/10
- `dd-MM-yyyy` → 10-03-2024
- `MM/dd/yyyy` → 03/10/2024
- `yyyy-MM-dd HH:mm:ss` → 2024-03-10 14:30:00
- `yyyy-MM-dd'T'HH:mm:ss.SSSZZ` → 2024-03-10T14:30:00.000+00:00
- `yyyy-MM-dd'T'HH:mm:ss'Z'` → 2024-03-10T14:30:00Z

## Usage Commands

### Run Bronze Layer for Specific Tables
```python
from orchestrator import ETLOrchestrator

config_path = "/Workspace/databricks-etl-framework/config"
orchestrator = ETLOrchestrator(config_path, spark)

# CSV ingestion
orchestrator.run_bronze_layer(table_names=["transactions"])

# JSON ingestion
orchestrator.run_bronze_layer(table_names=["events"])

# External table ingestion
orchestrator.run_bronze_layer(table_names=["inventory"])

# Multiple tables at once
orchestrator.run_bronze_layer(table_names=["transactions", "events", "inventory"])

# All enabled tables
orchestrator.run_bronze_layer()
```

### Query Bronze Tables
```python
# View data
display(spark.table("bronze.transactions"))
display(spark.table("bronze.events"))
display(spark.table("bronze.inventory"))

# Check schema
spark.table("bronze.transactions").printSchema()

# Count rows
spark.table("bronze.transactions").count()

# View metadata columns
spark.sql("""
    SELECT 
        transaction_id,
        ingestion_timestamp,
        source_file,
        source_system,
        etl_process_date
    FROM bronze.transactions
    LIMIT 10
""").show()
```

## Troubleshooting

### CSV Issues

**Problem**: Schema mismatch or incorrect data types
```json
"read_options": {
    "header": "true",
    "inferSchema": "false"  // Set to false and define schema explicitly
}
```

**Problem**: Special characters not parsed correctly
```json
"read_options": {
    "delimiter": "|",       // Change delimiter
    "quote": "'",           // Change quote char
    "escape": "\\"          // Set escape char
}
```

**Problem**: Date parsing errors
```json
"read_options": {
    "dateFormat": "dd/MM/yyyy",  // Match your date format
    "mode": "PERMISSIVE"          // Don't fail on parse errors
}
```

### JSON Issues

**Problem**: Multi-line JSON not parsing
```json
"read_options": {
    "multiLine": "true"  // Enable multi-line mode
}
```

**Problem**: Nested structures not loading
```json
"schema": {
    "nested_field": "struct<field1:string,field2:int>"  // Define struct schema
}
```

**Problem**: Timestamp format errors
```json
"read_options": {
    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"  // Match exact format
}
```

### External Table Issues

**Problem**: Table not found
```sql
-- Verify table exists
SHOW TABLES IN external_db;
DESCRIBE EXTENDED external_db.inventory_table;
```

**Problem**: Permission denied
```sql
-- Grant permissions
GRANT SELECT ON TABLE external_db.inventory_table TO USER your_user;
```

## Best Practices

1. **Always define schema explicitly** for CSV and JSON sources
2. **Set inferSchema to false** for production workloads
3. **Use PERMISSIVE mode** initially, then switch to FAILFAST after validation
4. **Test with small sample files** before processing large datasets
5. **Monitor source_file column** to track which files were processed
6. **Use partition_columns** for better query performance
7. **Enable read_options logging** during initial development
8. **Validate data types** after ingestion using printSchema()

## Performance Tips

- Use wildcard paths (`*.csv`, `*.json`) for automatic file discovery
- Enable partition pruning with proper partition_columns
- Use columnar formats (Parquet) for external tables when possible
- Consider converting CSV/JSON to Delta for better performance
- Adjust parallelism in pipeline_config.json for large files
- Monitor ingestion_timestamp to track processing time
