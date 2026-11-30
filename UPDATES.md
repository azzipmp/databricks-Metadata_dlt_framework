# CSV, JSON, and External Table Ingestion - Update Summary

## Overview
Updated the Databricks ETL Framework to support ingesting CSV files, JSON files, and external tables from RAW to Bronze layer, in addition to the existing Delta table support.

## Changes Made

### 1. Core Framework Updates

#### `src/utils/base_transformation.py`
- **Enhanced `read_source()` method** to support multiple source formats:
  - **CSV**: Added support with configurable options (header, delimiter, dateFormat, encoding, etc.)
  - **JSON**: Added support for both single-line and multi-line JSON with custom parsing options
  - **External Tables**: Added ability to read from external Hive/Spark tables
  - **Delta/Parquet**: Retained existing support with flexible read options
  
- **Features**:
  - Format-specific default options (e.g., header=true for CSV)
  - User-configurable read options via `read_options` parameter
  - Comprehensive error handling and logging
  - Row count validation after reading

#### `src/bronze/bronze_layer.py`
- **Updated `transform()` method** to:
  - Accept `read_options` from table configuration
  - Apply schema casting for CSV and JSON sources
  - Maintain backward compatibility with existing Delta sources

- **Added `_apply_schema_casting()` method**:
  - Casts columns to target data types specified in schema
  - Handles missing columns by adding them with null values
  - Ensures data type consistency for CSV and JSON sources
  - Provides detailed logging for troubleshooting

### 2. Configuration Updates

#### `config/metadata/table_config.json`
Added example configurations for new source types:

1. **CSV Source Example** (`transactions`):
   - Wildcard path support (`/mnt/raw/transactions/*.csv`)
   - Custom delimiter and date format options
   - Schema definition with proper data types
   - Header and null value handling

2. **JSON Source Example** (`events`):
   - Newline-delimited JSON support
   - Timestamp format configuration
   - Corrupt record handling
   - Multi-line JSON option available

3. **External Table Example** (`inventory`):
   - Reference to external Hive/Spark table
   - Full schema definition
   - Partition support

### 3. Documentation Updates

#### `README.md`
- Added "Multiple Source Formats" to features list
- Updated Bronze Layer section with supported formats
- Added new "Source Formats" configuration section with examples for:
  - Delta Tables
  - CSV Files
  - JSON Files
  - External Tables
- Included best practices and usage notes

#### `EXAMPLES.md`
- Added Example 2: Ingesting CSV Files
  - Complete configuration example
  - List of supported CSV options
  - Usage instructions
  
- Added Example 3: Ingesting JSON Files
  - Single-line and multi-line JSON examples
  - Supported JSON options
  - Timestamp parsing examples
  
- Added Example 4: Ingesting from External Tables
  - External table creation SQL
  - Configuration example
  - Usage instructions

- Renumbered subsequent examples (5-11)

#### `TESTING.md`
- Added comprehensive test cases for:
  - CSV ingestion with special characters and delimiters
  - JSON ingestion (single-line and multi-line)
  - External table ingestion
  - Schema casting validation
  - Metadata enrichment verification

### 4. Example Notebook

#### `notebooks/05_csv_json_ingestion_example.py`
Created a complete end-to-end example notebook demonstrating:
- Sample CSV file generation
- Sample JSON file generation
- External table creation
- Bronze layer ingestion for all three formats
- Metadata column verification
- Schema validation
- Statistics and summaries

## Supported Read Options

### CSV Options
- `header`: First line is header (default: "true")
- `inferSchema`: Automatically infer data types (default: "true")
- `delimiter`: Field delimiter (default: ",")
- `quote`: Quote character (default: "\"")
- `escape`: Escape character (default: "\\")
- `nullValue`: String for null values
- `dateFormat`: Date column format
- `timestampFormat`: Timestamp column format
- `encoding`: File encoding (default: "UTF-8")
- `mode`: Parse mode (PERMISSIVE/DROPMALFORMED/FAILFAST)

### JSON Options
- `multiLine`: JSON spans multiple lines (default: "false")
- `mode`: Parse mode (PERMISSIVE/DROPMALFORMED/FAILFAST)
- `columnNameOfCorruptRecord`: Column for malformed records
- `dateFormat`: Date column format
- `timestampFormat`: Timestamp column format
- `primitivesAsString`: Infer primitives as strings
- `allowComments`: Allow comments in JSON
- `allowUnquotedFieldNames`: Allow unquoted fields

### External Table Options
- No additional options needed
- Table must exist in Hive metastore
- Use fully qualified name: `database.table_name`

## Usage Examples

### CSV Configuration
```json
{
  "source_name": "transactions",
  "source_type": "csv",
  "source_path": "/mnt/raw/transactions/*.csv",
  "schema": {
    "transaction_id": "string",
    "amount": "decimal(10,2)"
  },
  "read_options": {
    "header": "true",
    "delimiter": ",",
    "dateFormat": "yyyy-MM-dd"
  }
}
```

### JSON Configuration
```json
{
  "source_name": "events",
  "source_type": "json",
  "source_path": "/mnt/raw/events/*.json",
  "schema": {
    "event_id": "string",
    "timestamp": "timestamp"
  },
  "read_options": {
    "multiLine": "false",
    "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSZZ"
  }
}
```

### External Table Configuration
```json
{
  "source_name": "inventory",
  "source_type": "external",
  "source_path": "external_db.inventory_table",
  "schema": {
    "inventory_id": "string",
    "quantity": "int"
  }
}
```

## Backward Compatibility

All changes are fully backward compatible:
- Existing Delta table configurations continue to work unchanged
- Default `source_type` is still "delta"
- No breaking changes to existing code or configurations
- New features are opt-in via configuration

## Testing Recommendations

1. **Unit Tests**: Test each source format independently
2. **Integration Tests**: Test end-to-end pipeline with mixed sources
3. **Schema Validation**: Verify data type casting works correctly
4. **Performance Tests**: Compare ingestion performance across formats
5. **Error Handling**: Test with malformed files and corrupt data

## Next Steps

To use the new functionality:

1. Update your `table_config.json` with CSV/JSON/external table configurations
2. Ensure source files are accessible in the specified paths
3. Run the bronze layer pipeline: `orchestrator.run_bronze_layer()`
4. Verify data in bronze tables
5. Continue with silver and gold layer processing

## Benefits

- **Flexibility**: Ingest from multiple source formats without code changes
- **Consistency**: Same metadata enrichment and audit columns for all formats
- **Maintainability**: Configuration-driven approach reduces code complexity
- **Scalability**: Leverage Spark's native readers for optimal performance
- **Extensibility**: Easy to add more formats in the future
