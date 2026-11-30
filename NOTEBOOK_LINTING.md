# Notebook Linting Notes

## Expected "Errors" in Databricks Notebooks

When editing Databricks notebooks (`.py` files) in VS Code, you will see linting warnings that are **not actual errors**. These are expected and the code will work correctly in Databricks.

### Databricks Global Variables

The following variables are automatically available in all Databricks notebook cells:

#### `spark`
- **Type**: `SparkSession`
- **Description**: The main entry point for Spark functionality
- **Usage**: 
  ```python
  df = spark.read.csv("/path/to/file.csv")
  spark.sql("SELECT * FROM table")
  spark.table("database.table")
  ```

#### `dbutils`
- **Type**: `DBUtils`
- **Description**: Databricks utilities for file system, widgets, secrets, and more
- **Usage**:
  ```python
  dbutils.fs.ls("/mnt/data")
  dbutils.widgets.dropdown("param", "default", ["opt1", "opt2"])
  value = dbutils.widgets.get("param")
  dbutils.secrets.get(scope="scope", key="key")
  ```

#### `display`
- **Type**: Function
- **Description**: Displays DataFrames and visualizations in the notebook output
- **Usage**:
  ```python
  display(df)
  display(spark.table("table_name"))
  ```

### Import Resolution Warnings

The following imports will show warnings in VS Code but work correctly in Databricks:

```python
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, lit, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType

# Custom framework imports
from bronze.bronze_layer import BronzeTransformation
from silver.silver_layer import SilverTransformation
from gold.gold_layer import GoldTransformation
from utils.config_reader import ConfigReader
from utils.logger import get_logger
from orchestrator import ETLOrchestrator
```

## How to Suppress These Warnings

If you want to suppress these linting warnings in VS Code, you can:

### Option 1: Add Type Hints Comments (Already Done)

We've added comments to clarify:
```python
# Note: spark, dbutils, and display are global variables provided by Databricks runtime
# They are available in all Databricks notebook cells
```

### Option 2: Use Type Ignore Comments

For specific lines:
```python
spark.table("table_name")  # type: ignore
dbutils.fs.ls("/path")  # type: ignore
display(df)  # type: ignore
```

### Option 3: Configure Pylance/Pyright Settings

Add to `.vscode/settings.json`:
```json
{
  "python.analysis.extraPaths": [
    "/databricks/python"
  ],
  "python.analysis.diagnosticSeverityOverrides": {
    "reportUndefinedVariable": "none"
  }
}
```

### Option 4: Use Try-Except for Type Checkers

```python
try:
    from typing import TYPE_CHECKING
    if TYPE_CHECKING:
        from pyspark.sql import SparkSession
        from dbruntime.dbutils import DBUtils
        spark: SparkSession
        dbutils: DBUtils
        def display(df): ...
except ImportError:
    pass
```

## Testing Notebooks Locally

To test notebook logic locally without Databricks:

1. **Create mock objects**:
   ```python
   from unittest.mock import Mock
   
   # Mock Databricks globals
   spark = SparkSession.builder.appName("test").getOrCreate()
   dbutils = Mock()
   display = print
   ```

2. **Use pytest with spark fixture**:
   ```python
   import pytest
   from pyspark.sql import SparkSession
   
   @pytest.fixture(scope="session")
   def spark():
       return SparkSession.builder \
           .master("local[*]") \
           .appName("test") \
           .getOrCreate()
   
   def test_notebook_logic(spark):
       # Your test here
       pass
   ```

## Actual Errors to Watch For

While the above warnings are expected, watch out for these **real errors**:

✗ **Syntax errors**: Missing colons, incorrect indentation
✗ **Import errors**: Incorrect module paths for custom code
✗ **Type errors**: Passing wrong types to functions
✗ **Logic errors**: Incorrect DataFrame operations
✗ **Configuration errors**: Wrong paths in config files

## Running Notebooks in Databricks

When you upload and run these notebooks in Databricks:

1. All `spark`, `dbutils`, and `display` references will work
2. All PySpark imports will resolve correctly
3. Custom framework imports will work if paths are set correctly with `sys.path.append()`

## Summary

**Bottom Line**: The linting warnings for `spark`, `dbutils`, `display`, and import resolution in notebook files are **normal and expected**. The code will work correctly in Databricks. Focus on logic errors and actual runtime issues instead.

---

**Files affected**:
- `notebooks/02_bronze_layer.py` ✓
- `notebooks/05_csv_json_ingestion_example.py` ✓
- All other notebook files in the `notebooks/` folder

**Status**: Fixed - Comments added to clarify Databricks global variables
