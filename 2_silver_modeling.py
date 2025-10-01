# silver_ingestion.py
"""
Silver Layer Ingestion for Beverage Sales Star Schema

This script reads Bronze tables and builds a Star Schema in the Silver layer:
- Dimensions: dim_channel, dim_brand, dim_package, dim_date
- Fact: beverage_sales_fct

All tables are saved as Delta tables in the Silver layer.
"""

from pyspark.sql.functions import monotonically_increasing_id, to_date, col
from utils import get_logger, get_spark
from pyspark.sql.types import DecimalType

class SilverIngestion:
    """
    Silver Layer Ingestion for Star Schema.

    Attributes:
        bronze_channel_table (str): Bronze table for channel group.
        bronze_sales_table (str): Bronze table for beverage sales.
        spark (SparkSession): Spark session.
        logger (Logger): Logger instance.
    """

    def __init__(self, bronze_channel_table: str, bronze_sales_table: str):
        """
        Initialize SilverIngestion instance.

        Args:
            bronze_channel_table (str): Bronze table for channel group.
            bronze_sales_table (str): Bronze table for beverage sales.
        """
        self.bronze_channel_table = bronze_channel_table
        self.bronze_sales_table = bronze_sales_table
        self.spark = None
        self.logger = get_logger(__name__)

    def start_spark(self):
        """
        Initialize SparkSession.
        """
        self.spark = get_spark("SilverIngestion")
        self.logger.info("SparkSession initialized.")

    def build_dim_channel(self):
        """
        Build dim_channel dimension from Bronze channel table.

        Columns:
            - channel_id (unique id)
            - channel_name (trade_chnl_desc)
            - channel_group (trade_group_desc)
            - channel_type (trade_type_desc)
        """
        df = self.df_channel.select(
            col("trade_chnl_desc").alias("channel_name"),
            col("trade_group_desc").alias("channel_group"),
            col("trade_type_desc").alias("channel_type")
        ).dropDuplicates()

        df = df.withColumn("channel_id", monotonically_increasing_id())
        df.write.format("delta").mode("overwrite").saveAsTable("abinbev.silver.dim_channel")
        self.dim_channel = df
        self.logger.info("dim_channel created.")

    def build_dim_brand(self):
        """
        Build dim_brand dimension from Bronze sales table.

        Columns:
            - brand_id (unique id)
            - brand_code (ce_brand_flvr)
            - brand_name (brand_nm)
        """
        df = self.df_sales.select(
            col("ce_brand_flvr").alias("brand_code"),
            col("brand_nm").alias("brand_name")
        ).dropDuplicates()

        df = df.withColumn("brand_id", monotonically_increasing_id())
        df.write.format("delta").mode("overwrite").saveAsTable("abinbev.silver.dim_brand")
        self.dim_brand = df
        self.logger.info("dim_brand created.")

    def build_dim_package(self):
        """
        Build dim_package dimension from Bronze sales table.

        Columns:
            - package_id (unique id)
            - package_category_code (pkg_cat)
            - package_category_name (pkg_cat_desc)
            - package_name (tsr_pckg_nm)
        """
        df = self.df_sales.select(
            col("pkg_cat").alias("package_category_code"),
            col("pkg_cat_desc").alias("package_category_name"),
            col("tsr_pckg_nm").alias("package_name")
        ).dropDuplicates()

        df = df.withColumn("package_id", monotonically_increasing_id())
        df.write.format("delta").mode("overwrite").saveAsTable("abinbev.silver.dim_package")
        self.dim_package = df
        self.logger.info("dim_package created.")

    def build_dim_date(self):
        """
        Build dim_date dimension from Bronze sales table.

        Columns:
            - date_id (unique id)
            - sale_date (converted to date)
            - year
            - month
            - period
        """
        df = self.df_sales.select(
            to_date(col("date"), "M/d/yyyy").alias("sale_date"),
            col("year"),
            col("month"),
            col("period")
        ).dropDuplicates()

        df = df.withColumn("date_id", monotonically_increasing_id())
        df.write.format("delta").mode("overwrite").saveAsTable("abinbev.silver.dim_date")
        self.dim_date = df
        self.logger.info("dim_date created.")

    def build_dim_region(self):
        """
        Build dim_region dimension from Bronze sales table.

        Columns:
            - region_id (unique id)
            - region_name
        """
        df = self.df_sales.select(
            col("Btlr_Org_LVL_C_Desc").alias("region_name")
        ).dropDuplicates()

        df = df.withColumn("region_id", monotonically_increasing_id())

        df.write.format("delta").mode("overwrite").saveAsTable("abinbev.silver.dim_region")
        self.dim_region = df
        self.logger.info("dim_region created.")

    def build_fact_sales(self):
        """
        Build beverage_sales_fct fact table by joining all dimensions with sales.

        Columns:
            - sale_id (unique id)
            - channel_id
            - brand_id
            - package_id
            - date_id
            - region_id
            - dollar_volume
        """
        df = self.df_sales \
            .join(
                self.dim_channel,
                (self.df_sales.trade_chnl_desc == self.dim_channel.channel_name),
                how="left"
            ).join(
                self.dim_brand,
                (self.df_sales.ce_brand_flvr == self.dim_brand.brand_code) &
                (self.df_sales.brand_nm == self.dim_brand.brand_name),
                how="left"
            ).join(
                self.dim_package,
                (self.df_sales.pkg_cat == self.dim_package.package_category_code) &
                (self.df_sales.pkg_cat_desc == self.dim_package.package_category_name) &
                (self.df_sales.tsr_pckg_nm == self.dim_package.package_name),
                how="left"
            ).join(
                self.dim_date,
                to_date(self.df_sales.date, "M/d/yyyy") == self.dim_date.sale_date,
                how="left"
            ).join(
                self.dim_region,
                (self.df_sales.btlr_org_lvl_c_desc == self.dim_region.region_name),
                how="left"
            )

        df_fact = df.select(
            monotonically_increasing_id().alias("sale_id"),
            col("channel_id"),
            col("brand_id"),
            col("package_id"),
            col("date_id"),
            col("region_id"),
            col("dollar_volume").cast(DecimalType(10,2)).alias("dollar_volume")
        )

        df_fact.write.format("delta").mode("overwrite").saveAsTable("abinbev.silver.fct_beverage_sales")
        self.logger.info("beverage_sales_fct created.")

    def process(self):
        """
        Execute the full Silver layer processing:
        - Read Bronze tables
        - Build all dimensions
        - Build fact table
        """
        self.df_channel = self.spark.table(self.bronze_channel_table)
        self.df_sales = self.spark.table(self.bronze_sales_table)

        self.build_dim_channel()
        self.build_dim_brand()
        self.build_dim_package()
        self.build_dim_date()
        self.build_dim_region()
        self.build_fact_sales()

        self.logger.info("Silver layer processing complete.")


if __name__ == "__main__":
    ingestion = SilverIngestion(
        bronze_channel_table='abinbev.bronze.tb_channel_group',
        bronze_sales_table='abinbev.bronze.tb_beverage_sales'
    )
    ingestion.start_spark()
    ingestion.process()
