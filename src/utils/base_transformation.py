"""
Base Transformation Module
Base class for all ETL transformations
"""

from abc import ABC, abstractmethod
from typing import Optional, Dict, Any
from pyspark.sql import DataFrame, SparkSession
from datetime import datetime
import time

from ..utils.logger import get_logger
from ..utils.config_reader import ConfigReader


class BaseTransformation(ABC):
    """Base class for all ETL transformations"""
    
    def __init__(self, spark: SparkSession, config_reader: ConfigReader, layer: str):
        """
        Initialize Base Transformation
        
        Args:
            spark: Spark session
            config_reader: Configuration reader instance
            layer: Layer name (bronze, silver, gold)
        """
        self.spark = spark
        self.config_reader = config_reader
        self.layer = layer
        self.logger = get_logger(f"{layer}_transformation")
        self.layer_config = config_reader.get_layer_config(layer)
        self.storage_config = config_reader.get_storage_config()
        self.db_config = config_reader.get_database_config()
    
    @abstractmethod
    def transform(self, table_config: Dict[str, Any]) -> DataFrame:
        """
        Execute transformation logic
        
        Args:
            table_config: Table configuration dictionary
            
        Returns:
            Transformed DataFrame
        """
        pass
    
    def read_source(self, source_path: str, source_format: str = "delta", read_options: Dict[str, Any] = None) -> DataFrame:
        """
        Read source data with support for multiple formats
        
        Args:
            source_path: Path to source data
            source_format: Format of source data (delta, csv, json, parquet, external)
            read_options: Additional read options for the specific format
            
        Returns:
            Source DataFrame
        """
        try:
            self.logger.info(f"Reading source data from {source_path} with format {source_format}")
            
            read_options = read_options or {}
            
            if source_format.lower() == "external":
                # Read from external table using table name
                df = self.spark.table(source_path)
                self.logger.info(f"Successfully read from external table {source_path}")
            elif source_format.lower() == "csv":
                # CSV read with common defaults
                reader = self.spark.read.format("csv")
                
                # Apply default CSV options if not specified
                default_csv_options = {
                    "header": "true",
                    "inferSchema": "true",
                    "ignoreLeadingWhiteSpace": "true",
                    "ignoreTrailingWhiteSpace": "true"
                }
                
                # Merge with user-provided options (user options take precedence)
                merged_options = {**default_csv_options, **read_options}
                
                for key, value in merged_options.items():
                    reader = reader.option(key, value)
                
                df = reader.load(source_path)
                self.logger.info(f"Successfully read CSV from {source_path}")
                
            elif source_format.lower() == "json":
                # JSON read with common defaults
                reader = self.spark.read.format("json")
                
                # Apply default JSON options if not specified
                default_json_options = {
                    "multiLine": "false",
                }
                
                # Merge with user-provided options
                merged_options = {**default_json_options, **read_options}
                
                for key, value in merged_options.items():
                    reader = reader.option(key, value)
                
                df = reader.load(source_path)
                self.logger.info(f"Successfully read JSON from {source_path}")
                
            else:
                # Delta, Parquet, or other formats
                reader = self.spark.read.format(source_format)
                
                # Apply any user-provided options
                for key, value in read_options.items():
                    reader = reader.option(key, value)
                
                df = reader.load(source_path)
                self.logger.info(f"Successfully read {source_format} from {source_path}")
            
            self.logger.info(f"Successfully created source DataFrame for {source_path}")
            return df
            
        except Exception as e:
            self.logger.error(f"Failed to read source data: {str(e)}")
            raise
    
    def read_table(self, table_name: str) -> DataFrame:
        """
        Read data from a Delta table
        
        Args:
            table_name: Fully qualified table name
            
        Returns:
            DataFrame
        """
        try:
            self.logger.info(f"Reading table {table_name}")
            df = self.spark.table(table_name)
            return df
        except Exception as e:
            self.logger.error(f"Failed to read table {table_name}: {str(e)}")
            raise
    
    def write_data(
        self, 
        df: DataFrame, 
        target_table: str, 
        partition_columns: list = None,
        mode: str = None
    ) -> int:
        """
        Write DataFrame to target table
        
        Args:
            df: DataFrame to write
            target_table: Target table name
            partition_columns: List of partition columns
            mode: Write mode (append, overwrite, merge)
            
        Returns:
            Number of rows written
        """
        try:
            write_mode = mode or self.layer_config.get("mode", "append")
            format_type = self.layer_config.get("format", "delta")
            
            self.logger.info(
                f"Writing data to {target_table}",
                mode=write_mode,
                format=format_type
            )
            
            # Get row count before writing
            row_count = df.count()
            
            # Prepare write operation
            writer = df.write.format(format_type).mode(write_mode)
            
            # Add partitioning if specified
            if partition_columns:
                writer = writer.partitionBy(*partition_columns)
            
            # Enable merge schema if configured
            if self.layer_config.get("merge_schema", False):
                writer = writer.option("mergeSchema", "true")
            
            # Write data
            writer.saveAsTable(target_table)
            
            self.logger.info(
                f"Successfully wrote {row_count} rows to {target_table}"
            )
            
            return row_count
            
        except Exception as e:
            self.logger.error(f"Failed to write data to {target_table}: {str(e)}")
            raise
    
    def add_audit_columns(self, df: DataFrame) -> DataFrame:
        """
        Add standard audit columns to DataFrame
        
        Args:
            df: Input DataFrame
            
        Returns:
            DataFrame with audit columns
        """
        from pyspark.sql.functions import current_timestamp, current_date, lit
        
        return (df
                .withColumn("etl_insert_timestamp", current_timestamp())
                .withColumn("etl_update_timestamp", current_timestamp())
                .withColumn("etl_process_date", current_date())
                .withColumn("etl_layer", lit(self.layer))
               )
    
    def execute(self, table_config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Execute complete transformation workflow
        
        Args:
            table_config: Table configuration
            
        Returns:
            Execution metrics dictionary
        """
        table_name = table_config.get("source_name")
        start_time = time.time()
        
        try:
            self.logger.log_transformation_start(self.layer, table_name)
            
            # Execute transformation
            transformed_df = self.transform(table_config)
            
            # Write to target
            target_table = table_config.get(f"{self.layer}_table")
            partition_columns = table_config.get("partition_columns", [])
            
            row_count = self.write_data(
                transformed_df,
                target_table,
                partition_columns
            )
            
            duration = time.time() - start_time
            self.logger.log_transformation_end(
                self.layer, 
                table_name, 
                row_count, 
                duration
            )
            
            return {
                "status": "success",
                "table": table_name,
                "layer": self.layer,
                "row_count": row_count,
                "duration_seconds": duration,
                "timestamp": datetime.now().isoformat()
            }
            
        except Exception as e:
            duration = time.time() - start_time
            self.logger.error(
                f"Transformation failed for {table_name}",
                error=str(e),
                duration_seconds=duration
            )
            
            return {
                "status": "failed",
                "table": table_name,
                "layer": self.layer,
                "error": str(e),
                "duration_seconds": duration,
                "timestamp": datetime.now().isoformat()
            }
