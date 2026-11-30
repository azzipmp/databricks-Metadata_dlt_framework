"""
Logger Module
Centralized logging for the ETL framework
"""

import logging
import sys
from datetime import datetime
from typing import Optional


class ETLLogger:
    """Custom logger for ETL framework"""
    
    def __init__(self, name: str, log_level: str = "INFO"):
        """
        Initialize ETL Logger
        
        Args:
            name: Logger name
            log_level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        """
        self.logger = logging.getLogger(name)
        self.logger.setLevel(getattr(logging, log_level.upper()))
        
        # Remove existing handlers
        self.logger.handlers = []
        
        # Console handler
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(getattr(logging, log_level.upper()))
        
        # Formatter
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        console_handler.setFormatter(formatter)
        
        self.logger.addHandler(console_handler)
    
    def debug(self, message: str, **kwargs):
        """Log debug message"""
        self.logger.debug(self._format_message(message, **kwargs))
    
    def info(self, message: str, **kwargs):
        """Log info message"""
        self.logger.info(self._format_message(message, **kwargs))
    
    def warning(self, message: str, **kwargs):
        """Log warning message"""
        self.logger.warning(self._format_message(message, **kwargs))
    
    def error(self, message: str, **kwargs):
        """Log error message"""
        self.logger.error(self._format_message(message, **kwargs))
    
    def critical(self, message: str, **kwargs):
        """Log critical message"""
        self.logger.critical(self._format_message(message, **kwargs))
    
    def _format_message(self, message: str, **kwargs) -> str:
        """Format log message with additional context"""
        if kwargs:
            context = " | ".join([f"{k}={v}" for k, v in kwargs.items()])
            return f"{message} | {context}"
        return message
    
    def log_transformation_start(self, layer: str, table: str):
        """Log transformation start"""
        self.info(f"Starting {layer} transformation", table=table, timestamp=datetime.now())
    
    def log_transformation_end(self, layer: str, table: str, row_count: int, duration_seconds: float):
        """Log transformation completion"""
        self.info(
            f"Completed {layer} transformation",
            table=table,
            row_count=row_count,
            duration_seconds=round(duration_seconds, 2),
            timestamp=datetime.now()
        )
    
    def log_dq_check(self, table: str, rule: str, passed: bool, violation_count: int = 0):
        """Log data quality check result"""
        status = "PASSED" if passed else "FAILED"
        self.info(
            f"DQ Check {status}",
            table=table,
            rule=rule,
            violation_count=violation_count
        )
    
    def log_error_with_context(self, error: Exception, context: dict):
        """Log error with additional context"""
        self.error(f"Error occurred: {str(error)}", **context)


def get_logger(name: str, log_level: str = "INFO") -> ETLLogger:
    """
    Factory function to create logger instances
    
    Args:
        name: Logger name
        log_level: Logging level
        
    Returns:
        ETLLogger instance
    """
    return ETLLogger(name, log_level)
