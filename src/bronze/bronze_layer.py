"""
Bronze layer transformations for Spark Declarative Pipelines.
"""

from typing import Dict, Any, Callable
from pyspark.sql import DataFrame
from pyspark.sql.functions import current_timestamp, current_date, input_file_name, lit
from pyspark import pipelines as dp

from ..utils.base_transformation import BaseTransformation


class BronzeTransformation(BaseTransformation):
    """Bronze layer transformation - raw data ingestion using Spark Declarative Pipelines."""
    
    def __init__(self, spark, config_reader):
        """
        Initialize Bronze Transformation
        
        Args:
            spark: Spark session
            config_reader: Configuration reader instance
        """
        super().__init__(spark, config_reader, "bronze")
        self.dlt_tables_created = []
    
    def transform(self, table_config: Dict[str, Any]) -> DataFrame:
        """
        Transform data for bronze layer with support for multiple source types
        
        Args:
            table_config: Table configuration dictionary
            
        Returns:
            Transformed DataFrame
        """
        # Read source data
        source_path = table_config.get("source_path")
        source_format = table_config.get("source_type", "delta")
        read_options = table_config.get("read_options", {})
        
        df = self.read_source(source_path, source_format, read_options)
        
        # Apply schema enforcement for CSV/JSON if schema is provided
        if source_format.lower() in ["csv", "json"] and table_config.get("schema"):
            df = self._apply_schema_casting(df, table_config)
        
        # Add metadata columns if configured
        if self.layer_config.get("add_metadata_columns", True):
            df = self._add_bronze_metadata(df, table_config)
        
        # Add audit columns
        df = self.add_audit_columns(df)
        
        return df
    
    def create_dlt_bronze_table(self, table_config: Dict[str, Any]) -> Callable:
        """
        Create a declarative pipeline materialized view for the bronze layer
        
        Args:
            table_config: Table configuration dictionary
            
        Returns:
            Decorated materialized view function
        """
        table_name = table_config.get("source_name")
        bronze_table = table_config.get("bronze_table", f"bronze_{table_name}")
        partition_columns = table_config.get("partition_columns", [])
        comment = f"Bronze layer table for {table_name} - Raw ingestion"
        
        # Define the table function
        @dp.materialized_view(
            name=bronze_table.split(".")[-1],  # Extract table name without database
            comment=comment,
            partition_cols=partition_columns if partition_columns else None,
            table_properties={
                "quality": "bronze",
                "pipelines.autoOptimize.managed": "true",
                "delta.autoOptimize.optimizeWrite": "true",
                "delta.autoOptimize.autoCompact": "true"
            }
        )
        def bronze_table_func():
            """Bronze materialized view definition."""
            return self.transform(table_config)
        
        self.dlt_tables_created.append(bronze_table)
        return bronze_table_func
    
    def _add_bronze_metadata(self, df: DataFrame, table_config: Dict[str, Any]) -> DataFrame:
        """
        Add bronze layer metadata columns
        
        Args:
            df: Input DataFrame
            table_config: Table configuration
            
        Returns:
            DataFrame with metadata columns
        """
        metadata_columns = self.layer_config.get("metadata_columns", {})
        
        # Add configured metadata columns
        for col_name, col_expression in metadata_columns.items():
            if col_expression == "current_timestamp()":
                df = df.withColumn(col_name, current_timestamp())
            elif col_expression == "current_date()":
                df = df.withColumn(col_name, current_date())
            elif col_expression == "_metadata.file_path":
                df = df.withColumn(col_name, input_file_name())
            else:
                # Use expr for complex expressions
                from pyspark.sql.functions import expr
                df = df.withColumn(col_name, expr(col_expression))
        
        # Add source system info
        df = df.withColumn("source_system", lit(table_config.get("source_name")))
        
        return df
    
    def create_bronze_table(self, table_config: Dict[str, Any]):
        """
        Create bronze table if it doesn't exist
        
        Args:
            table_config: Table configuration
        """
        table_name = table_config.get("bronze_table")
        partition_columns = table_config.get("partition_columns", [])
        
        try:
            # Check if table exists
            self.spark.sql(f"DESCRIBE TABLE {table_name}")
            self.logger.info(f"Bronze table {table_name} already exists")
        except Exception:
            # Create table
            self.logger.info(f"Creating bronze table {table_name}")
            
            # Build schema DDL
            schema = table_config.get("schema", {})
            schema_ddl = ", ".join([f"{col} {dtype}" for col, dtype in schema.items()])
            
            # Add metadata and audit columns
            metadata_cols = """
                , ingestion_timestamp TIMESTAMP
                , source_file STRING
                , ingestion_date DATE
                , source_system STRING
                , etl_insert_timestamp TIMESTAMP
                , etl_update_timestamp TIMESTAMP
                , etl_process_date DATE
                , etl_layer STRING
            """
            
            partition_clause = ""
            if partition_columns:
                partition_clause = f"PARTITIONED BY ({', '.join(partition_columns)})"
            
            create_table_sql = f"""
                CREATE TABLE IF NOT EXISTS {table_name} (
                    {schema_ddl}
                    {metadata_cols}
                )
                USING DELTA
                {partition_clause}
            """
            
            self.spark.sql(create_table_sql)
            self.logger.info(f"Successfully created bronze table {table_name}")
    
    def _apply_schema_casting(self, df: DataFrame, table_config: Dict[str, Any]) -> DataFrame:
        """
        Apply schema casting for CSV and JSON files
        
        Args:
            df: Input DataFrame with inferred schema
            table_config: Table configuration with target schema
            
        Returns:
            DataFrame with casted schema
        """
        from pyspark.sql.functions import col
        
        target_schema = table_config.get("schema", {})
        
        if not target_schema:
            return df
        
        self.logger.info(f"Applying schema casting for {table_config.get('source_name')}")
        
        # Cast each column to target data type
        select_cols = []
        for col_name, col_type in target_schema.items():
            if col_name in df.columns:
                select_cols.append(col(col_name).cast(col_type).alias(col_name))
            else:
                # Add missing column with null values
                from pyspark.sql.functions import lit
                select_cols.append(lit(None).cast(col_type).alias(col_name))
        
        df = df.select(*select_cols)
        self.logger.info("Schema casting completed")
        
        return df
