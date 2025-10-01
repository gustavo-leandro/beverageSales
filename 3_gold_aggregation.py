# gold_ingestion.py
"""
Gold Layer Ingestion for Beverage Sales Rankings

This script reads Silver tables and builds Gold tables in Delta format:
- Gold Tables:
    1. gold_channel_region_rank: Ranking of Trade Groups (channel_group) by region.
    2. gold_brand_region_rank: Ranking of Brands (brand_name) by region.

All tables are saved as Delta tables in the Gold layer.
"""

from pyspark.sql.functions import col, sum, row_number
from pyspark.sql.window import Window
from utils import get_logger, get_spark

class GoldIngestion:
    """
    Gold Layer Ingestion for Beverage Sales Rankings.

    Attributes:
        silver_sales_table (str): Silver fact table for beverage sales.
        silver_dim_channel_table (str): Silver dimension table for channel.
        silver_dim_brand_table (str): Silver dimension table for brand.
        silver_dim_region_table (str): Silver dimension table for region.
        spark (SparkSession): Spark session.
        logger (Logger): Logger instance.
    """

    def __init__(self, silver_sales_table: str, silver_dim_channel_table: str,
                 silver_dim_brand_table: str, silver_dim_region_table: str):
        """
        Initialize GoldIngestion instance.

        Args:
            silver_sales_table (str): Silver fact table.
            silver_dim_channel_table (str): Silver dimension table for channels.
            silver_dim_brand_table (str): Silver dimension table for brands.
            silver_dim_region_table (str): Silver dimension table for regions.
        """
        self.silver_sales_table = silver_sales_table
        self.silver_dim_channel_table = silver_dim_channel_table
        self.silver_dim_brand_table = silver_dim_brand_table
        self.silver_dim_region_table = silver_dim_region_table
        self.spark = None
        self.logger = get_logger(__name__)

    def start_spark(self):
        """Initialize SparkSession."""
        self.spark = get_spark("GoldIngestion")
        self.logger.info("SparkSession initialized.")

    def build_gold_region_channel_rank(self):
        """
        Build Gold table ranking channel_group by region.

        Columns:
            - region_name
            - channel_group
            - channel_type
            - total_sales
            - rank_channel
        """
        df_sales = self.spark.table(self.silver_sales_table)
        df_channel = self.spark.table(self.silver_dim_channel_table)
        df_region = self.spark.table(self.silver_dim_region_table)

        df = (
            df_sales
            .join(df_channel, on='channel_id', how='left')
            .join(df_region, on='region_id', how='left')
            .groupBy('region_name', 'channel_group')
            .agg(sum(col('dollar_volume')).alias('total_sales'))
        )

        window_spec = Window.partitionBy('region_name').orderBy(col('total_sales').desc())
        df = df.withColumn('rank_channel', row_number().over(window_spec))

        df.write.format('delta').mode('overwrite').saveAsTable('abinbev.gold.tb_channel_sale_by_region_desc')
        self.logger.info("tb_channel_sale_by_region_desc created.")

    def build_gold_region_brand_rank(self):
        """
        Build Gold table ranking worse brand_name by region.

        Columns:
            - region_name
            - brand_name
            - total_sales
            - rank_brand
        """
        df_sales = self.spark.table(self.silver_sales_table)
        df_brand = self.spark.table(self.silver_dim_brand_table)
        df_region = self.spark.table(self.silver_dim_region_table)

        df = (
            df_sales
            .join(df_brand, on='brand_id', how='left')
            .join(df_region, on='region_id', how='left')
            .groupBy('region_name', 'brand_name')
            .agg(sum(col('dollar_volume')).alias('total_sales'))
        )

        window_spec = Window.partitionBy('region_name').orderBy(col('total_sales').asc())
        df = df.withColumn('rank_brand', row_number().over(window_spec))

        df.write.format('delta').mode('overwrite').saveAsTable('abinbev.gold.tb_brand_sale_by_region_asc')
        self.logger.info("tb_brand_sale_by_region_asc created.")

    def process(self):
        """Execute the full Gold layer processing: build both Gold tables."""
        self.build_gold_region_channel_rank()
        self.build_gold_region_brand_rank()
        self.logger.info("Gold layer processing complete.")


if __name__ == "__main__":
    ingestion = GoldIngestion(
        silver_sales_table='abinbev.silver.fct_beverage_sales',
        silver_dim_channel_table='abinbev.silver.dim_channel',
        silver_dim_brand_table='abinbev.silver.dim_brand',
        silver_dim_region_table='abinbev.silver.dim_region'
    )
    ingestion.start_spark()
    ingestion.process()
