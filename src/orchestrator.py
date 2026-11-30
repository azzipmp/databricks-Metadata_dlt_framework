"""
ETL Pipeline Orchestrator
Main orchestration module for the metadata-driven ETL framework
"""

from typing import List, Dict, Any
from pyspark.sql import SparkSession
import time
from datetime import datetime

from .utils.config_reader import ConfigReader
from .utils.logger import get_logger
from .bronze.bronze_layer import BronzeTransformation
from .silver.silver_layer import SilverTransformation
from .gold.gold_layer import GoldTransformation


class ETLOrchestrator:
    """Main ETL pipeline orchestrator"""
    
    def __init__(self, config_path: str, spark: SparkSession = None):
        """
        Initialize ETL Orchestrator
        
        Args:
            config_path: Path to configuration directory
            spark: Spark session (optional, will create if not provided)
        """
        self.config_reader = ConfigReader(config_path)
        self.spark = spark or self._create_spark_session()
        self.logger = get_logger("etl_orchestrator")
        
        # Initialize layer transformations
        self.bronze_layer = BronzeTransformation(self.spark, self.config_reader)
        self.silver_layer = SilverTransformation(self.spark, self.config_reader)
        self.gold_layer = GoldTransformation(self.spark, self.config_reader)
        
        # Pipeline configuration
        self.pipeline_config = self.config_reader.get_pipeline_config()
    
    def _create_spark_session(self) -> SparkSession:
        """Create Spark session with configured settings"""
        spark_config = self.config_reader.get_spark_config()
        
        builder = SparkSession.builder.appName("Metadata-Driven-ETL")
        
        # Apply Spark configurations
        for key, value in spark_config.items():
            builder = builder.config(key, value)
        
        return builder.getOrCreate()
    
    def create_databases(self):
        """Create databases if they don't exist"""
        db_config = self.config_reader.get_database_config()
        
        for db_key, db_name in db_config.items():
            try:
                self.spark.sql(f"CREATE DATABASE IF NOT EXISTS {db_name}")
                self.logger.info(f"Database {db_name} ready")
            except Exception as e:
                self.logger.error(f"Failed to create database {db_name}: {str(e)}")
    
    def run_bronze_layer(self, table_names: List[str] = None) -> List[Dict[str, Any]]:
        """
        Run bronze layer transformations
        
        Args:
            table_names: List of specific tables to process (None for all)
            
        Returns:
            List of execution results
        """
        self.logger.info("=" * 80)
        self.logger.info("STARTING BRONZE LAYER PROCESSING")
        self.logger.info("=" * 80)
        
        results = []
        enabled_tables = self.config_reader.get_enabled_tables()
        
        # Filter tables if specified
        if table_names:
            enabled_tables = [t for t in enabled_tables if t.get("source_name") in table_names]
        
        for table_config in enabled_tables:
            table_name = table_config.get("source_name")
            
            try:
                # Create bronze table if needed
                self.bronze_layer.create_bronze_table(table_config)
                
                # Execute transformation
                result = self.bronze_layer.execute(table_config)
                results.append(result)
                
            except Exception as e:
                self.logger.error(f"Bronze layer failed for {table_name}: {str(e)}")
                results.append({
                    "status": "failed",
                    "table": table_name,
                    "layer": "bronze",
                    "error": str(e)
                })
        
        self._log_layer_summary("BRONZE", results)
        return results
    
    def run_silver_layer(self, table_names: List[str] = None) -> List[Dict[str, Any]]:
        """
        Run silver layer transformations
        
        Args:
            table_names: List of specific tables to process (None for all)
            
        Returns:
            List of execution results
        """
        self.logger.info("=" * 80)
        self.logger.info("STARTING SILVER LAYER PROCESSING")
        self.logger.info("=" * 80)
        
        results = []
        enabled_tables = self.config_reader.get_enabled_tables()
        
        # Filter tables if specified
        if table_names:
            enabled_tables = [t for t in enabled_tables if t.get("source_name") in table_names]
        
        for table_config in enabled_tables:
            table_name = table_config.get("source_name")
            
            try:
                # Execute transformation
                result = self.silver_layer.execute(table_config)
                results.append(result)
                
            except Exception as e:
                self.logger.error(f"Silver layer failed for {table_name}: {str(e)}")
                results.append({
                    "status": "failed",
                    "table": table_name,
                    "layer": "silver",
                    "error": str(e)
                })
        
        self._log_layer_summary("SILVER", results)
        return results
    
    def run_gold_layer(self, transformation_names: List[str] = None) -> List[Dict[str, Any]]:
        """
        Run gold layer transformations
        
        Args:
            transformation_names: List of specific transformations to run (None for all)
            
        Returns:
            List of execution results
        """
        self.logger.info("=" * 80)
        self.logger.info("STARTING GOLD LAYER PROCESSING")
        self.logger.info("=" * 80)
        
        results = []
        gold_transformations = self.config_reader.get_gold_transformations()
        
        # Filter transformations if specified
        if transformation_names:
            gold_transformations = [
                t for t in gold_transformations 
                if t.get("name") in transformation_names
            ]
        
        for transformation_config in gold_transformations:
            try:
                result = self.gold_layer.execute_gold_transformation(transformation_config)
                results.append(result)
                
            except Exception as e:
                transformation_name = transformation_config.get("name")
                self.logger.error(f"Gold transformation failed for {transformation_name}: {str(e)}")
                results.append({
                    "status": "failed",
                    "transformation": transformation_name,
                    "layer": "gold",
                    "error": str(e)
                })
        
        self._log_layer_summary("GOLD", results)
        return results
    
    def run_full_pipeline(
        self, 
        table_names: List[str] = None,
        layers: List[str] = None
    ) -> Dict[str, Any]:
        """
        Run complete ETL pipeline
        
        Args:
            table_names: List of specific tables to process (None for all)
            layers: List of layers to run (None for all: bronze, silver, gold)
            
        Returns:
            Complete pipeline execution summary
        """
        self.logger.info("=" * 80)
        self.logger.info("STARTING FULL ETL PIPELINE")
        self.logger.info(f"Pipeline: {self.pipeline_config['pipeline']['name']}")
        self.logger.info(f"Version: {self.pipeline_config['pipeline']['version']}")
        self.logger.info("=" * 80)
        
        start_time = time.time()
        pipeline_results = {
            "pipeline_name": self.pipeline_config["pipeline"]["name"],
            "start_time": datetime.now().isoformat(),
            "layers": {}
        }
        
        # Determine which layers to run
        layers_to_run = layers or ["bronze", "silver", "gold"]
        
        try:
            # Create databases
            self.create_databases()
            
            # Run Bronze Layer
            if "bronze" in layers_to_run:
                bronze_results = self.run_bronze_layer(table_names)
                pipeline_results["layers"]["bronze"] = bronze_results
            
            # Run Silver Layer
            if "silver" in layers_to_run:
                silver_results = self.run_silver_layer(table_names)
                pipeline_results["layers"]["silver"] = silver_results
            
            # Run Gold Layer
            if "gold" in layers_to_run:
                gold_results = self.run_gold_layer()
                pipeline_results["layers"]["gold"] = gold_results
            
            # Calculate overall statistics
            pipeline_results["status"] = "completed"
            pipeline_results["end_time"] = datetime.now().isoformat()
            pipeline_results["duration_seconds"] = time.time() - start_time
            
            self._log_pipeline_summary(pipeline_results)
            
        except Exception as e:
            pipeline_results["status"] = "failed"
            pipeline_results["error"] = str(e)
            pipeline_results["end_time"] = datetime.now().isoformat()
            pipeline_results["duration_seconds"] = time.time() - start_time
            
            self.logger.error(f"Pipeline execution failed: {str(e)}")
        
        return pipeline_results
    
    def _log_layer_summary(self, layer: str, results: List[Dict[str, Any]]):
        """Log summary statistics for a layer"""
        self.logger.info("=" * 80)
        self.logger.info(f"{layer} LAYER SUMMARY")
        self.logger.info("=" * 80)
        
        total = len(results)
        successful = sum(1 for r in results if r.get("status") == "success")
        failed = sum(1 for r in results if r.get("status") == "failed")
        total_rows = sum(r.get("row_count", 0) for r in results if r.get("status") == "success")
        total_duration = sum(r.get("duration_seconds", 0) for r in results)
        
        self.logger.info(f"Total transformations: {total}")
        self.logger.info(f"Successful: {successful}")
        self.logger.info(f"Failed: {failed}")
        self.logger.info(f"Total rows processed: {total_rows:,}")
        self.logger.info(f"Total duration: {total_duration:.2f} seconds")
        self.logger.info("=" * 80)
    
    def _log_pipeline_summary(self, pipeline_results: Dict[str, Any]):
        """Log complete pipeline summary"""
        self.logger.info("=" * 80)
        self.logger.info("PIPELINE EXECUTION SUMMARY")
        self.logger.info("=" * 80)
        self.logger.info(f"Status: {pipeline_results['status']}")
        self.logger.info(f"Duration: {pipeline_results['duration_seconds']:.2f} seconds")
        
        for layer, results in pipeline_results.get("layers", {}).items():
            successful = sum(1 for r in results if r.get("status") == "success")
            total = len(results)
            self.logger.info(f"{layer.upper()}: {successful}/{total} successful")
        
        self.logger.info("=" * 80)


def main():
    """Main entry point for the ETL pipeline"""
    import sys
    import os
    
    # Get config path from environment or use default
    config_path = os.environ.get("ETL_CONFIG_PATH", "/dbfs/config")
    
    # Create orchestrator
    orchestrator = ETLOrchestrator(config_path)
    
    # Run full pipeline
    results = orchestrator.run_full_pipeline()
    
    # Exit with appropriate code
    if results["status"] == "failed":
        sys.exit(1)
    else:
        sys.exit(0)


if __name__ == "__main__":
    main()
