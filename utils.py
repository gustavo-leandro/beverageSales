# utils.py
import logging
from pyspark.sql import SparkSession

def get_logger(name: str = None) -> logging.Logger:
    """
    Initialize and return a logger instance.
    
    Args:
        name (str): Optional logger name (usually __name__).
    Returns:
        logging.Logger: Configured logger instance.
    """
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    )
    return logging.getLogger(name)

def get_spark(app_name: str = "SparkApp"):
    """
    Get or create a SparkSession. Reuses existing session in Databricks if available.
    
    Args:
        app_name (str): Spark application name.
    Returns:
        SparkSession: Active SparkSession instance.
    """
    try:
        return spark
    except NameError:
        # Local SparkSession creation
        return SparkSession.builder.appName(app_name).getOrCreate()
