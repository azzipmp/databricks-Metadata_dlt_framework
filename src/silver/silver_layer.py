"""
Silver layer transformations for Spark Declarative Pipelines.
"""

from typing import Dict, Any, List, Callable
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, trim, upper, lower, regexp_replace, to_timestamp, 
    to_date, row_number, expr, when, current_timestamp
)
from pyspark.sql.window import Window
from pyspark import pipelines as dp

from ..utils.base_transformation import BaseTransformation
from ..dq.dq_engine import DataQualityEngine


class SilverTransformation(BaseTransformation):
    """Silver layer transformation - data cleansing and validation using Spark Declarative Pipelines."""
    
    def __init__(self, spark, config_reader):
        """
        Initialize Silver Transformation
        
        Args:
            spark: Spark session
            config_reader: Configuration reader instance
        """
        super().__init__(spark, config_reader, "silver")
        self.dq_engine = DataQualityEngine(spark, config_reader)
        self.dlt_tables_created = []
    
    def transform(self, table_config: Dict[str, Any]) -> DataFrame:
        """
        Transform data for silver layer
        
        Args:
            table_config: Table configuration dictionary
            
        Returns:
            Transformed DataFrame
        """
        # Read from the bronze dataset declared in this pipeline.
        bronze_table = table_config.get("bronze_table")
        df = self.spark.read.table(bronze_table.split(".")[-1])
        
        # Get transformation configuration
        table_name = table_config.get("source_name")
        transformation_config = self.config_reader.get_silver_transformations(table_name)
        
        if transformation_config and transformation_config.get("enabled", True):
            # Apply transformations
            transformations = transformation_config.get("transformations", [])
            for transform in transformations:
                df = self._apply_transformation(df, transform)
        
        # DQ rules are applied via pipeline expectations in create_dlt_silver_table.
        # Add audit columns
        df = self.add_audit_columns(df)
        
        return df
    
    def create_dlt_silver_table(self, table_config: Dict[str, Any]) -> Callable:
        """
        Create a declarative materialized view for the silver layer with expectations
        
        Args:
            table_config: Table configuration dictionary
            
        Returns:
            Decorated materialized view function
        """
        table_name = table_config.get("source_name")
        silver_table = table_config.get("silver_table", f"silver_{table_name}")
        partition_columns = table_config.get("partition_columns", [])
        comment = f"Silver layer table for {table_name} - Cleansed and validated"
        
        # Get DQ rules for this table
        dq_rules = self.config_reader.get_dq_rules_for_table(table_config)
        expectations = self.dq_engine.generate_dlt_expectations(dq_rules)
        
        # Define the table function with expectations
        @dp.materialized_view(
            name=silver_table.split(".")[-1],
            comment=comment,
            partition_cols=partition_columns if partition_columns else None,
            table_properties={
                "quality": "silver",
                "pipelines.autoOptimize.managed": "true",
                "delta.autoOptimize.optimizeWrite": "true",
                "delta.autoOptimize.autoCompact": "true"
            }
        )
        @dp.expect_all(expectations.get("expect", {}))
        @dp.expect_all_or_drop(expectations.get("expect_or_drop", {}))
        @dp.expect_all_or_fail(expectations.get("expect_or_fail", {}))
        def silver_table_func():
            """Silver materialized view definition with data quality expectations."""
            return self.transform(table_config)
        
        self.dlt_tables_created.append(silver_table)
        return silver_table_func
    
    def _apply_transformation(self, df: DataFrame, transform_config: Dict[str, Any]) -> DataFrame:
        """
        Apply a single transformation
        
        Args:
            df: Input DataFrame
            transform_config: Transformation configuration
            
        Returns:
            Transformed DataFrame
        """
        transform_type = transform_config.get("type")
        
        if transform_type == "trim":
            return self._apply_trim(df, transform_config)
        
        elif transform_type == "uppercase":
            return self._apply_uppercase(df, transform_config)
        
        elif transform_type == "lowercase":
            return self._apply_lowercase(df, transform_config)
        
        elif transform_type == "cast":
            return self._apply_cast(df, transform_config)
        
        elif transform_type == "remove_duplicates":
            return self._remove_duplicates(df, transform_config)
        
        elif transform_type == "add_audit_columns":
            return self._add_custom_audit_columns(df, transform_config)
        
        elif transform_type == "add_calculated_column":
            return self._add_calculated_columns(df, transform_config)
        
        else:
            self.logger.warning(f"Unknown transformation type: {transform_type}")
            return df
    
    def _apply_trim(self, df: DataFrame, config: Dict[str, Any]) -> DataFrame:
        """Apply trim transformation to specified columns"""
        columns = config.get("columns", [])
        for column in columns:
            if column in df.columns:
                df = df.withColumn(column, trim(col(column)))
        return df
    
    def _apply_uppercase(self, df: DataFrame, config: Dict[str, Any]) -> DataFrame:
        """Apply uppercase transformation to specified columns"""
        columns = config.get("columns", [])
        for column in columns:
            if column in df.columns:
                df = df.withColumn(column, upper(col(column)))
        return df
    
    def _apply_lowercase(self, df: DataFrame, config: Dict[str, Any]) -> DataFrame:
        """Apply lowercase transformation to specified columns"""
        columns = config.get("columns", [])
        for column in columns:
            if column in df.columns:
                df = df.withColumn(column, lower(col(column)))
        return df
    
    def _apply_cast(self, df: DataFrame, config: Dict[str, Any]) -> DataFrame:
        """Apply type casting to specified columns"""
        columns = config.get("columns", {})
        for column, target_type in columns.items():
            if column in df.columns:
                df = df.withColumn(column, col(column).cast(target_type))
        return df
    
    def _remove_duplicates(self, df: DataFrame, config: Dict[str, Any]) -> DataFrame:
        """
        Remove duplicates based on partition and order
        
        Args:
            df: Input DataFrame
            config: Configuration with partition_by and order_by
            
        Returns:
            Deduplicated DataFrame
        """
        partition_by = config.get("partition_by", [])
        order_by = config.get("order_by", [])
        
        if not partition_by:
            return df.dropDuplicates()
        
        # Parse order_by (e.g., "updated_date desc")
        order_cols = []
        for order_expr in order_by:
            parts = order_expr.split()
            if len(parts) == 2 and parts[1].lower() == "desc":
                order_cols.append(col(parts[0]).desc())
            else:
                order_cols.append(col(parts[0]))
        
        # Create window specification
        window_spec = Window.partitionBy(*[col(c) for c in partition_by]).orderBy(order_cols)
        
        # Add row number and filter
        df = df.withColumn("_row_num", row_number().over(window_spec))
        df = df.filter(col("_row_num") == 1).drop("_row_num")
        
        return df
    
    def _add_custom_audit_columns(self, df: DataFrame, config: Dict[str, Any]) -> DataFrame:
        """Add custom audit columns with expressions"""
        columns = config.get("columns", {})
        for col_name, col_expr in columns.items():
            df = df.withColumn(col_name, expr(col_expr))
        return df
    
    def _add_calculated_columns(self, df: DataFrame, config: Dict[str, Any]) -> DataFrame:
        """Add calculated columns"""
        columns = config.get("columns", {})
        for col_name, col_expr in columns.items():
            df = df.withColumn(col_name, expr(col_expr))
        return df
    
    def merge_to_silver(
        self, 
        df: DataFrame, 
        table_config: Dict[str, Any]
    ) -> int:
        """
        Merge data into silver table using SCD Type 1
        
        Args:
            df: Source DataFrame
            table_config: Table configuration
            
        Returns:
            Number of rows affected
        """
        target_table = table_config.get("silver_table")
        primary_keys = table_config.get("primary_key", [])
        
        if not primary_keys:
            # If no primary key, use append mode
            return self.write_data(df, target_table)
        
        # Check if table exists
        try:
            self.spark.table(target_table)
            table_exists = True
        except Exception:
            table_exists = False
            self.logger.info(f"Silver table {target_table} does not exist, will create")
        
        if not table_exists:
            # Create table on first run
            return self.write_data(df, target_table, mode="overwrite")
        
        # Perform merge (SCD Type 1)
        temp_view = f"temp_{table_config.get('source_name')}_silver"
        df.createOrReplaceTempView(temp_view)
        
        # Build merge condition
        merge_condition = " AND ".join([f"target.{pk} = source.{pk}" for pk in primary_keys])
        
        # Get all columns except primary keys for update
        update_cols = [c for c in df.columns if c not in primary_keys]
        update_set = ", ".join([f"target.{c} = source.{c}" for c in update_cols])
        
        # Build merge SQL
        merge_sql = f"""
            MERGE INTO {target_table} AS target
            USING {temp_view} AS source
            ON {merge_condition}
            WHEN MATCHED THEN
                UPDATE SET {update_set}
            WHEN NOT MATCHED THEN
                INSERT *
        """
        
        self.logger.info(f"Executing merge into {target_table}")
        self.spark.sql(merge_sql)
        
        return df.count()
