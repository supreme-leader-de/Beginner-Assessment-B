from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from config.config import DB_URL, DB_PROPERTIES
from utils.logger import logger


spark = SparkSession.builder.appName("Transform_orders").config(
        "spark.jars",
        r"C:\jdbc\mysql-connector-j-9.7.0.jar"
    ).getOrCreate()

df = spark.read.jdbc(
    url=DB_URL,
    table="orders",
    properties=DB_PROPERTIES
)

df = df.dropDuplicates(["order_id"])
logger.info(f"Drop Duplicates")

df.select([count(when(col(c).isNull(),c)).alias(c) for c in df.columns]).show()
logger.info(f"Check Nulls")

df = df.filter(col("quantity") > 0)
logger.info(f"Validate Quantity")

df = df.filter(col("order_date") <= current_date())
logger.info(f"Remove Invalid Dates")

logger.info(f"show cleaned data {df.show()}")

logger.info(f"Save transformed table")

df.write.jdbc(
    url=DB_URL,
    table="orders_clean",
    mode="overwrite",
    properties=DB_PROPERTIES
)