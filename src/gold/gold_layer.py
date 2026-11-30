"""
Gold layer transformations for Spark Declarative Pipelines.
"""

from typing import Dict, Any, List, Callable
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, sum as _sum, avg, count, max as _max, min as _min,
    count_distinct, expr, year, month, dayofmonth, quarter,
    current_timestamp
)
from pyspark import pipelines as dp

from ..utils.base_transformation import BaseTransformation


class GoldTransformation(BaseTransformation):
    """Gold layer transformation - business-level aggregations using Spark Declarative Pipelines."""
    
    def __init__(self, spark, config_reader):
        """
        Initialize Gold Transformation
        
        Args:
            spark: Spark session
            config_reader: Configuration reader instance
        """
        super().__init__(spark, config_reader, "gold")
        self.dlt_tables_created = []
    
    def transform(self, transformation_config: Dict[str, Any]) -> DataFrame:
        """
        Transform data for gold layer
        
        Args:
            transformation_config: Transformation configuration dictionary
            
        Returns:
            Transformed DataFrame
        """
        if not transformation_config.get("enabled", True):
            self.logger.info(f"Transformation {transformation_config.get('name')} is disabled")
            return None
        
        # Read source tables from the active pipeline.
        source_tables = transformation_config.get("source_tables", [])
        
        if len(source_tables) == 1:
            # Single table - read from the active pipeline.
            table_name = source_tables[0].split(".")[-1]
            df = self.spark.read.table(table_name)
        else:
            # Join multiple tables
            df = self._join_pipeline_tables(transformation_config)
        
        # Apply filters
        filters = transformation_config.get("filters", [])
        for filter_expr in filters:
            df = df.filter(filter_expr)
        
        # Apply transformations
        transformations = transformation_config.get("transformations", [])
        for transform in transformations:
            df = self._apply_transformation(df, transform)
        
        # Apply aggregations if specified
        transformation_type = transformation_config.get("transformation_type")
        
        if transformation_type == "aggregation":
            df = self._apply_aggregations(df, transformation_config)
        elif transformation_type == "enrichment":
            # Already transformed above
            pass
        
        # Add audit columns
        df = self.add_audit_columns(df)
        
        return df
    
    def _join_pipeline_tables(self, config: Dict[str, Any]) -> DataFrame:
        """
        Join multiple source datasets in the declarative pipeline
        
        Args:
            config: Transformation configuration with join conditions
            
        Returns:
            Joined DataFrame
        """
        source_tables = config.get("source_tables", [])
        join_conditions = config.get("join_conditions", [])
        
        # Read the first dataset from the active pipeline.
        first_table = source_tables[0].split(".")[-1]
        df = self.spark.read.table(first_table)
        
        # Join remaining tables
        for join_config in join_conditions:
            right_table = join_config.get("right_table").split(".")[-1]
            join_type = join_config.get("join_type", "inner")
            join_keys = join_config.get("join_keys", [])
            
            right_df = self.spark.read.table(right_table)
            
            # Build join condition
            df = df.join(right_df, on=join_keys, how=join_type)
        
        return df
    
    def create_dlt_gold_table(self, transformation_config: Dict[str, Any], table_type: str = "table") -> Callable:
        """
        Create a declarative materialized view or temporary view for the gold layer
        
        Args:
            transformation_config: Transformation configuration dictionary
            table_type: Output kind - "table" (materialized view) or "view" (temporary view)
            
        Returns:
            Decorated pipeline dataset function
        """
        target_table = transformation_config.get("target_table", transformation_config.get("name"))
        comment = transformation_config.get("description", f"Gold layer table - {target_table}")
        partition_columns = transformation_config.get("partition_columns", [])
        
        if table_type == "view":
            decorator = dp.temporary_view(name=target_table.split(".")[-1], comment=comment)
        else:
            decorator = dp.materialized_view(
                name=target_table.split(".")[-1],
                comment=comment,
                partition_cols=partition_columns if partition_columns else None,
                table_properties={
                    "quality": "gold",
                    "pipelines.autoOptimize.managed": "true",
                    "delta.autoOptimize.optimizeWrite": "true",
                    "delta.autoOptimize.autoCompact": "true"
                }
            )

        @decorator
        def gold_table_func():
            """Gold materialized view or temporary view definition."""
            return self.transform(transformation_config)
        
        self.dlt_tables_created.append(target_table)
        return gold_table_func
    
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
        
        if transform_type == "add_calculated_column":
            return self._add_calculated_columns(df, transform_config)
        
        elif transform_type == "add_date_columns":
            return self._add_date_columns(df, transform_config)
        
        else:
            self.logger.warning(f"Unknown transformation type: {transform_type}")
            return df
    
    def _add_calculated_columns(self, df: DataFrame, config: Dict[str, Any]) -> DataFrame:
        """Add calculated columns using expressions"""
        columns = config.get("columns", {})
        for col_name, col_expr in columns.items():
            df = df.withColumn(col_name, expr(col_expr))
        return df
    
    def _add_date_columns(self, df: DataFrame, config: Dict[str, Any]) -> DataFrame:
        """
        Add date part columns from a timestamp column
        
        Args:
            df: Input DataFrame
            config: Configuration with source_column and date_parts
            
        Returns:
            DataFrame with date columns
        """
        source_column = config.get("source_column")
        date_parts = config.get("date_parts", [])
        
        if source_column not in df.columns:
            self.logger.warning(f"Source column {source_column} not found")
            return df
        
        for date_part in date_parts:
            if date_part == "year":
                df = df.withColumn("year", year(col(source_column)))
            elif date_part == "month":
                df = df.withColumn("month", month(col(source_column)))
            elif date_part == "day":
                df = df.withColumn("day", dayofmonth(col(source_column)))
            elif date_part == "quarter":
                df = df.withColumn("quarter", quarter(col(source_column)))
        
        return df
    
    def _apply_aggregations(self, df: DataFrame, config: Dict[str, Any]) -> DataFrame:
        """
        Apply aggregations with group by
        
        Args:
            df: Input DataFrame
            config: Configuration with aggregations and group_by
            
        Returns:
            Aggregated DataFrame
        """
        aggregations = config.get("aggregations", [])
        group_by = config.get("group_by", [])
        
        if not aggregations:
            return df
        
        # Build aggregation expressions
        agg_exprs = []
        for agg in aggregations:
            column = agg.get("column")
            function = agg.get("function")
            alias = agg.get("alias", f"{function}_{column}")
            
            if function == "count":
                agg_exprs.append(count(col(column)).alias(alias))
            elif function == "count_distinct":
                agg_exprs.append(count_distinct(col(column)).alias(alias))
            elif function == "sum":
                agg_exprs.append(_sum(col(column)).alias(alias))
            elif function == "avg":
                agg_exprs.append(avg(col(column)).alias(alias))
            elif function == "max":
                agg_exprs.append(_max(col(column)).alias(alias))
            elif function == "min":
                agg_exprs.append(_min(col(column)).alias(alias))
            else:
                self.logger.warning(f"Unknown aggregation function: {function}")
        
        # Apply aggregation
        if group_by:
            df = df.groupBy(*[col(c) for c in group_by]).agg(*agg_exprs)
        else:
            df = df.agg(*agg_exprs)
        
        return df
    
    def execute_gold_transformation(self, transformation_config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Execute complete gold transformation workflow
        
        Args:
            transformation_config: Transformation configuration
            
        Returns:
            Execution metrics dictionary
        """
        import time
        from datetime import datetime
        
        transformation_name = transformation_config.get("name")
        target_table = transformation_config.get("target_table")
        
        start_time = time.time()
        
        try:
            self.logger.info(f"Starting gold transformation: {transformation_name}")
            
            # Execute transformation
            transformed_df = self.transform(transformation_config)
            
            if transformed_df is None:
                return {
                    "status": "skipped",
                    "transformation": transformation_name,
                    "reason": "Transformation disabled"
                }
            
            # Write to target
            write_mode = self.layer_config.get("mode", "overwrite")
            row_count = self.write_data(transformed_df, target_table, mode=write_mode)
            
            # Optimize table if configured
            if self.layer_config.get("optimize_tables", False):
                self._optimize_table(target_table, transformation_config)
            
            duration = time.time() - start_time
            self.logger.info(
                f"Completed gold transformation: {transformation_name}",
                row_count=row_count,
                duration_seconds=round(duration, 2)
            )
            
            return {
                "status": "success",
                "transformation": transformation_name,
                "target_table": target_table,
                "row_count": row_count,
                "duration_seconds": duration,
                "timestamp": datetime.now().isoformat()
            }
            
        except Exception as e:
            duration = time.time() - start_time
            self.logger.error(
                f"Gold transformation failed: {transformation_name}",
                error=str(e),
                duration_seconds=duration
            )
            
            return {
                "status": "failed",
                "transformation": transformation_name,
                "error": str(e),
                "duration_seconds": duration,
                "timestamp": datetime.now().isoformat()
            }
    
    def _optimize_table(self, table_name: str, config: Dict[str, Any]):
        """
        Optimize Delta table
        
        Args:
            table_name: Table name
            config: Configuration with z_order columns
        """
        try:
            self.logger.info(f"Optimizing table {table_name}")
            
            # Run OPTIMIZE
            self.spark.sql(f"OPTIMIZE {table_name}")
            
            # Apply Z-ORDER if specified
            z_order_cols = config.get("z_order_columns", [])
            if z_order_cols:
                z_order_clause = ", ".join(z_order_cols)
                self.spark.sql(f"OPTIMIZE {table_name} ZORDER BY ({z_order_clause})")
                self.logger.info(f"Applied Z-ORDER on columns: {z_order_clause}")
            
            self.logger.info(f"Successfully optimized {table_name}")
            
        except Exception as e:
            self.logger.warning(f"Failed to optimize table {table_name}: {str(e)}")
