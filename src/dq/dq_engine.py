"""
Data Quality Rules Engine
Validates data against configured DQ rules
"""

from typing import Dict, List, Any, Tuple
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, when, regexp_extract, length, count, lit, current_timestamp
import re

from ..utils.logger import get_logger
from ..utils.config_reader import ConfigReader


class DataQualityEngine:
    """Data Quality validation engine"""
    
    def __init__(self, spark: SparkSession, config_reader: ConfigReader):
        """
        Initialize DQ Engine
        
        Args:
            spark: Spark session
            config_reader: Configuration reader instance
        """
        self.spark = spark
        self.config_reader = config_reader
        self.logger = get_logger("dq_engine")
        self.dq_config = config_reader.get_dq_config()
    
    def validate_dataframe(
        self, 
        df: DataFrame, 
        table_config: Dict[str, Any]
    ) -> Tuple[DataFrame, Dict[str, Any]]:
        """
        Validate DataFrame against DQ rules
        
        Args:
            df: Input DataFrame
            table_config: Table configuration
            
        Returns:
            Tuple of (validated DataFrame, validation metrics)
        """
        if not self.dq_config.get("enabled", True):
            self.logger.info("Data quality checks disabled")
            return df.withColumn("dq_status", lit("skipped")), {}
        
        table_name = table_config.get("source_name")
        self.logger.info(f"Starting DQ validation for {table_name}")
        
        # Get applicable DQ rules
        dq_rules = self.config_reader.get_dq_rules_for_table(table_config)
        
        if not dq_rules:
            self.logger.info(f"No DQ rules configured for {table_name}")
            return df.withColumn("dq_status", lit("passed")), {}
        
        # Apply each rule
        validation_results = []
        df_with_flags = df
        
        for rule in dq_rules:
            df_with_flags, rule_result = self._apply_rule(df_with_flags, rule, table_name)
            validation_results.append(rule_result)
        
        # Add overall DQ status column
        df_with_flags = self._add_dq_status(df_with_flags, validation_results)
        
        # Calculate metrics
        metrics = self._calculate_metrics(df_with_flags, validation_results, table_name)
        
        # Handle quarantine
        if self.dq_config.get("quarantine_enabled", True):
            df_with_flags = self._handle_quarantine(df_with_flags, table_name)
        
        return df_with_flags, metrics
    
    def _apply_rule(
        self, 
        df: DataFrame, 
        rule: Dict[str, Any], 
        table_name: str
    ) -> Tuple[DataFrame, Dict[str, Any]]:
        """
        Apply a single DQ rule
        
        Args:
            df: Input DataFrame
            rule: Rule configuration
            table_name: Table name
            
        Returns:
            Tuple of (DataFrame with rule flag, rule result)
        """
        rule_id = rule.get("rule_id")
        rule_type = rule.get("rule_type")
        column = rule.get("column")
        
        self.logger.debug(f"Applying rule {rule_id} to column {column}")
        
        # Create rule flag column name
        flag_col = f"dq_flag_{rule_id}"
        
        # Apply rule based on type
        if rule_type == "not_null":
            df = df.withColumn(flag_col, col(column).isNotNull())
            
        elif rule_type == "regex":
            pattern = rule.get("pattern")
            df = df.withColumn(
                flag_col, 
                when(col(column).isNull(), True)
                .otherwise(col(column).rlike(pattern))
            )
            
        elif rule_type == "range":
            min_val = rule.get("min_value")
            max_val = rule.get("max_value")
            
            condition = lit(True)
            if min_val is not None:
                condition = condition & (col(column) >= min_val)
            if max_val is not None:
                condition = condition & (col(column) <= max_val)
            
            df = df.withColumn(
                flag_col,
                when(col(column).isNull(), True).otherwise(condition)
            )
            
        elif rule_type == "allowed_values":
            allowed = rule.get("allowed_values", [])
            df = df.withColumn(
                flag_col,
                when(col(column).isNull(), True)
                .otherwise(col(column).isin(allowed))
            )
        
        else:
            self.logger.warning(f"Unknown rule type: {rule_type}")
            df = df.withColumn(flag_col, lit(True))
        
        # Calculate violations
        total_count = df.count()
        violation_count = df.filter(col(flag_col) == False).count()
        passed = violation_count == 0
        
        # Log result
        self.logger.log_dq_check(
            table_name, 
            rule_id, 
            passed, 
            violation_count
        )
        
        rule_result = {
            "rule_id": rule_id,
            "rule_name": rule.get("rule_name"),
            "column": column,
            "passed": passed,
            "total_records": total_count,
            "violation_count": violation_count,
            "pass_rate": ((total_count - violation_count) / total_count * 100) if total_count > 0 else 0,
            "severity": rule.get("severity"),
            "action": rule.get("action")
        }
        
        return df, rule_result
    
    def _add_dq_status(self, df: DataFrame, validation_results: List[Dict[str, Any]]) -> DataFrame:
        """
        Add overall DQ status column
        
        Args:
            df: Input DataFrame
            validation_results: List of validation results
            
        Returns:
            DataFrame with dq_status column
        """
        # Get all flag columns
        flag_cols = [f"dq_flag_{r['rule_id']}" for r in validation_results]
        
        if not flag_cols:
            return df.withColumn("dq_status", lit("passed"))
        
        # Create combined condition
        from functools import reduce
        from pyspark.sql.functions import expr
        
        all_passed = reduce(lambda a, b: a & b, [col(flag_col) for flag_col in flag_cols])
        
        df = df.withColumn("dq_status", when(all_passed, "passed").otherwise("failed"))
        
        # Add individual violation columns for critical rules
        critical_rules = [r for r in validation_results if r["severity"] == "critical"]
        if critical_rules:
            critical_flags = [f"dq_flag_{r['rule_id']}" for r in critical_rules]
            any_critical_failed = reduce(
                lambda a, b: a | b, 
                [~col(flag_col) for flag_col in critical_flags]
            )
            df = df.withColumn("dq_critical_failure", any_critical_failed)
        
        return df
    
    def _calculate_metrics(
        self, 
        df: DataFrame, 
        validation_results: List[Dict[str, Any]], 
        table_name: str
    ) -> Dict[str, Any]:
        """
        Calculate DQ metrics
        
        Args:
            df: DataFrame with DQ flags
            validation_results: List of validation results
            table_name: Table name
            
        Returns:
            Metrics dictionary
        """
        total_records = df.count()
        passed_records = df.filter(col("dq_status") == "passed").count()
        failed_records = total_records - passed_records
        
        metrics = {
            "table_name": table_name,
            "total_records": total_records,
            "passed_records": passed_records,
            "failed_records": failed_records,
            "pass_rate": (passed_records / total_records * 100) if total_records > 0 else 0,
            "rules_executed": len(validation_results),
            "rules_passed": sum(1 for r in validation_results if r["passed"]),
            "rules_failed": sum(1 for r in validation_results if not r["passed"]),
            "rule_details": validation_results
        }
        
        return metrics
    
    def _handle_quarantine(self, df: DataFrame, table_name: str) -> DataFrame:
        """
        Handle quarantine for failed records
        
        Args:
            df: DataFrame with DQ status
            table_name: Table name
            
        Returns:
            DataFrame (failed records quarantined)
        """
        failed_df = df.filter(col("dq_status") == "failed")
        failed_count = failed_df.count()
        
        if failed_count > 0:
            quarantine_path = f"{self.config_reader.get_storage_config()['dq_quarantine_path']}/{table_name}"
            
            self.logger.warning(
                f"Quarantining {failed_count} failed records",
                table=table_name,
                path=quarantine_path
            )
            
            # Write to quarantine with timestamp
            failed_df.withColumn("quarantine_timestamp", current_timestamp()) \
                     .write \
                     .format("delta") \
                     .mode("append") \
                     .save(quarantine_path)
        
        # Return only passed records if configured
        if self.dq_config.get("fail_on_critical", True):
            critical_failures = df.filter(col("dq_critical_failure") == True).count()
            if critical_failures > 0:
                raise ValueError(f"Critical DQ failures detected: {critical_failures} records")
        
        return df
    
    def save_dq_metrics(self, metrics: Dict[str, Any]):
        """
        Save DQ metrics to audit table
        
        Args:
            metrics: Metrics dictionary
        """
        if not self.dq_config.get("log_violations", True):
            return
        
        metrics_table = self.dq_config.get("dq_metrics_table")
        
        if not metrics_table:
            return
        
        try:
            # Convert metrics to DataFrame
            from pyspark.sql import Row
            
            metrics_row = Row(
                table_name=metrics["table_name"],
                execution_timestamp=current_timestamp(),
                total_records=metrics["total_records"],
                passed_records=metrics["passed_records"],
                failed_records=metrics["failed_records"],
                pass_rate=metrics["pass_rate"],
                rules_executed=metrics["rules_executed"],
                rules_passed=metrics["rules_passed"],
                rules_failed=metrics["rules_failed"]
            )
            
            metrics_df = self.spark.createDataFrame([metrics_row])
            
            metrics_df.write.format("delta").mode("append").saveAsTable(metrics_table)
            
            self.logger.info(f"DQ metrics saved to {metrics_table}")
            
        except Exception as e:
            self.logger.error(f"Failed to save DQ metrics: {str(e)}")
    
    def generate_dlt_expectations(self, dq_rules: List[Dict[str, Any]]) -> Dict[str, Dict[str, str]]:
        """
        Generate declarative pipeline expectations from DQ rules
        
        Args:
            dq_rules: List of DQ rules
            
        Returns:
            Dictionary with expectation types mapping to rule_id -> expectation expression
        """
        expectations = {
            "expect": {},           # Log violations only
            "expect_or_drop": {},   # Drop rows that violate
            "expect_or_fail": {}    # Fail pipeline on violations
        }
        
        for rule in dq_rules:
            rule_id = rule.get("rule_id")
            rule_type = rule.get("rule_type")
            column = rule.get("column")
            action = rule.get("action", "warn")
            severity = rule.get("severity", "medium")
            
            # Generate expectation expression based on rule type
            expectation_expr = self._generate_expectation_expression(rule)
            
            # Map action to declarative pipeline expectation type.
            if action == "fail" or severity == "critical":
                expectations["expect_or_fail"][rule_id] = expectation_expr
            elif action == "quarantine" or action == "drop":
                expectations["expect_or_drop"][rule_id] = expectation_expr
            else:  # warn or log
                expectations["expect"][rule_id] = expectation_expr
        
        return expectations
    
    def _generate_expectation_expression(self, rule: Dict[str, Any]) -> str:
        """
        Generate pipeline expectation expression from a DQ rule
        
        Args:
            rule: DQ rule configuration
            
        Returns:
            Expectation expression as string
        """
        rule_type = rule.get("rule_type")
        column = rule.get("column")
        
        if rule_type == "not_null":
            return f"{column} IS NOT NULL"
        
        elif rule_type == "regex":
            pattern = rule.get("pattern")
            # Escape single quotes in pattern
            escaped_pattern = pattern.replace("'", "\\'")
            return f"rlike({column}, '{escaped_pattern}')"
        
        elif rule_type == "range":
            min_val = rule.get("min_value")
            max_val = rule.get("max_value")
            
            conditions = []
            if min_val is not None:
                conditions.append(f"{column} >= {min_val}")
            if max_val is not None:
                conditions.append(f"{column} <= {max_val}")
            
            if conditions:
                return " AND ".join(conditions)
            return "TRUE"
        
        elif rule_type == "allowed_values":
            allowed = rule.get("allowed_values", [])
            # Format values for SQL IN clause
            values_str = ", ".join([f"'{v}'" if isinstance(v, str) else str(v) for v in allowed])
            return f"{column} IN ({values_str})"
        
        else:
            self.logger.warning(f"Unknown rule type for pipeline expectation: {rule_type}")
            return "TRUE"
