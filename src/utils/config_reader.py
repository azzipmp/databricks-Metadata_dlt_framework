"""
Config Reader Module
Reads and parses all configuration files for the ETL framework
"""

import json
from typing import Dict, List, Any, Optional
from pathlib import Path


class ConfigReader:
    """Reads and manages all configuration files"""
    
    def __init__(self, config_base_path: str):
        """
        Initialize ConfigReader
        
        Args:
            config_base_path: Base path to configuration directory
        """
        self.config_base_path = Path(config_base_path)
        self.table_config = None
        self.dq_rules = None
        self.transformation_config = None
        self.pipeline_config = None
        
        self._load_all_configs()
    
    def _load_json_config(self, file_path: Path) -> Dict[str, Any]:
        """Load a JSON configuration file"""
        try:
            with open(file_path, 'r') as f:
                return json.load(f)
        except FileNotFoundError:
            raise FileNotFoundError(f"Configuration file not found: {file_path}")
        except json.JSONDecodeError as e:
            raise ValueError(f"Invalid JSON in {file_path}: {str(e)}")
    
    def _load_all_configs(self):
        """Load all configuration files"""
        # Load pipeline config
        pipeline_config_path = self.config_base_path / "pipeline_config.json"
        self.pipeline_config = self._load_json_config(pipeline_config_path)
        
        # Load metadata configs
        metadata_path = self.config_base_path / "metadata"
        self.table_config = self._load_json_config(metadata_path / "table_config.json")
        self.dq_rules = self._load_json_config(metadata_path / "dq_rules.json")
        self.transformation_config = self._load_json_config(metadata_path / "transformation_config.json")
    
    def get_pipeline_config(self) -> Dict[str, Any]:
        """Get pipeline configuration"""
        return self.pipeline_config
    
    def get_enabled_tables(self) -> List[Dict[str, Any]]:
        """Get list of enabled tables from configuration"""
        return [table for table in self.table_config.get("tables", []) 
                if table.get("enabled", True)]
    
    def get_table_config(self, table_name: str) -> Optional[Dict[str, Any]]:
        """
        Get configuration for a specific table
        
        Args:
            table_name: Name of the table (source_name)
            
        Returns:
            Table configuration dictionary or None if not found
        """
        for table in self.table_config.get("tables", []):
            if table.get("source_name") == table_name:
                return table
        return None
    
    def get_dq_rules_for_table(self, table_config: Dict[str, Any]) -> List[Dict[str, Any]]:
        """
        Get DQ rules for a specific table
        
        Args:
            table_config: Table configuration dictionary
            
        Returns:
            List of DQ rules applicable to the table
        """
        table_rules = table_config.get("dq_rules", [])
        all_rules = self.dq_rules.get("dq_rules", [])
        
        return [rule for rule in all_rules if rule.get("rule_id") in table_rules]
    
    def get_silver_transformations(self, table_name: str) -> Optional[Dict[str, Any]]:
        """
        Get silver layer transformations for a table
        
        Args:
            table_name: Name of the source table
            
        Returns:
            Transformation configuration or None
        """
        silver_configs = self.transformation_config.get("transformations", {}).get("silver", [])
        for config in silver_configs:
            if config.get("source_table") == f"bronze.{table_name}":
                return config
        return None
    
    def get_gold_transformations(self) -> List[Dict[str, Any]]:
        """Get all gold layer transformations"""
        return self.transformation_config.get("transformations", {}).get("gold", [])
    
    def get_spark_config(self) -> Dict[str, str]:
        """Get Spark configuration settings"""
        return self.pipeline_config.get("spark_config", {})
    
    def get_storage_config(self) -> Dict[str, str]:
        """Get storage configuration"""
        return self.pipeline_config.get("storage", {})
    
    def get_database_config(self) -> Dict[str, str]:
        """Get database configuration"""
        return self.pipeline_config.get("database", {})
    
    def get_dq_config(self) -> Dict[str, Any]:
        """Get data quality configuration"""
        return self.pipeline_config.get("data_quality", {})
    
    def get_layer_config(self, layer: str) -> Dict[str, Any]:
        """
        Get configuration for a specific layer
        
        Args:
            layer: Layer name (bronze, silver, gold)
            
        Returns:
            Layer configuration
        """
        return self.pipeline_config.get("layers", {}).get(layer, {})
