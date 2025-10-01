# bronze_ingestion.py
"""
Dynamic Bronze Table Ingestion

This script ingests CSV files from a local directory and saves them as Delta tables
in the Bronze layer. It supports multiple tables by parametrizing table name, file prefix, and input path.
"""

import argparse
from datetime import datetime, timedelta
from pathlib import Path
from utils import get_logger, get_spark
from pyspark.sql.functions import split, element_at


class BronzeIngestion:
    """
    Generic Bronze Table Ingestion.

    Attributes:
        table_name (str): Name of the Bronze table.
        file_prefix (str): Prefix of the CSV files to ingest.
        data_path (Path): Base path where CSV files are located.
        start_date (str): Start date YYYYMMDD.
        end_date (str): End date YYYYMMDD.
        sep (str): CSV separator (default is ',').
        encoding (str): File encoding (default is 'UTF-8').
        bronze_table (str): Unity Catalog table name.
        spark (SparkSession): Spark session.
        logger (Logger): Logger instance.
    """

    def __init__(self, table_name: str, file_prefix: str, data_path: str,
                 start_date: str = None, end_date: str = None, sep: str = ",",
                 encoding: str = "UTF-8"):
        self.table_name = table_name
        self.file_prefix = file_prefix
        self.data_path = Path(data_path)
        self.start_date = start_date or datetime.today().strftime('%Y%m%d')
        self.end_date = end_date or self.start_date
        self.sep = sep
        self.encoding = encoding
        self.bronze_table = f"abinbev.bronze.{self.table_name}"
        self.spark = None
        self.logger = get_logger(__name__)

    def _get_date_range(self) -> list:
        """
        Generate a list of dates (YYYYMMDD) from start_date to end_date inclusive.
        """
        start = datetime.strptime(self.start_date, "%Y%m%d")
        end = datetime.strptime(self.end_date, "%Y%m%d")
        delta = (end - start).days
        return [(start + timedelta(days=i)).strftime("%Y%m%d") for i in range(delta + 1)]
    
    def _sanitize_columns(self, df):
        """
        Replace invalid characters in column names with underscores.
        """
        new_columns = [
            col.strip().replace(" ", "_")
                    .replace("$", "dollar")
                    .replace("\n", "")
                    .replace("\t", "")
                    .replace("-", "_")
                    .replace("(", "")
                    .replace(")", "")
                    .lower()
                    for col in df.columns
        ]
        return df.toDF(*new_columns)

    def build_paths(self) -> list:
        """
        Build a list of CSV file paths based on prefix and full date range.
        """
        date_list = self._get_date_range()
        return [str(self.data_path / f"{self.file_prefix}_{d}.csv") for d in date_list]

    def start_spark(self):
        """
        Initialize SparkSession (reuse if already exists, e.g., Databricks).
        """
        self.spark = get_spark("BronzeIngestion")
        self.logger.info("SparkSession initialized.")

    def ingest(self):
        """
        Read CSVs and save as Delta table.
        """
        paths = self.build_paths()
        self.logger.info(f"Starting ingestion for table {self.table_name} with files: {paths}")

        df = (
            self.spark.read
            .option("header", True)
            .option("inferSchema", False)
            .option("sep", self.sep)
            .option("encoding", self.encoding)
            .csv(paths)
        )

        df = df.withColumn("filename", element_at(split(df["_metadata.file_path"], "/"),-1))
        df = self._sanitize_columns(df)

        df.write.format("delta").mode("overwrite").saveAsTable(self.bronze_table)
        self.logger.info(f"Table {self.bronze_table} saved and registered in Unity Catalog.")


def parse_args():
    parser = argparse.ArgumentParser(description="Generic Bronze Table Ingestion")
    parser.add_argument("--table_name", type=str, required=True, help="Name of the Bronze table")
    parser.add_argument("--file_prefix", type=str, required=True, help="CSV file prefix")
    parser.add_argument("--data_path", type=str, required=True, help="Base directory for CSV files")
    parser.add_argument("--start_date", type=str, help="Start date YYYYMMDD")
    parser.add_argument("--end_date", type=str, help="End date YYYYMMDD")
    parser.add_argument("--sep", type=str, default=",", help="Separador do CSV (default: ',')")
    parser.add_argument("--encoding", type=str, default="UTF-8", help="Encoding do CSV (default: 'UTF-8')")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()

    ingestion = BronzeIngestion(
        table_name=args.table_name,
        file_prefix=args.file_prefix,
        data_path=args.data_path,
        start_date=args.start_date,
        end_date=args.end_date,
        sep=args.sep,
        encoding=args.encoding
    )

    ingestion.start_spark()
    ingestion.ingest()
