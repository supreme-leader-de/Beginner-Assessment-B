from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from config.config import DB_URL, DB_PROPERTIES
from utils.logger import logger


spark = SparkSession.builder.appName("Transform_products").config(
        "spark.jars",
        r"C:\jdbc\mysql-connector-j-9.7.0.jar"
    ).getOrCreate()

df = spark.read.jdbc(
    url=DB_URL,
    table="products",
    properties=DB_PROPERTIES
)

logger.info(f"Show data {df.show()}")

df.select([count(when(col(c).isNull(),c)).alias(c) for c in df.columns]).show()
logger.info(f"Show Null counts")

df = df.dropDuplicates(["product_id"])
logger.info(f"Drop Duplicates")

df = df.filter(col("price") > 0)
logger.info(f"Filter invalid prices")

df = df.withColumn("category",upper(col("category")))
logger.info(f"Standardize category")

logger.info(f"show cleaned data {df.show()}")

logger.info(f"Save transformed table")

df.write.jdbc(
    url=DB_URL,
    table="products_clean",
    mode="overwrite",
    properties=DB_PROPERTIES
)