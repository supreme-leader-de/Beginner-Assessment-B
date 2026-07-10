from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from config.config import DB_URL, DB_PROPERTIES
from utils.logger import logger


spark = SparkSession.builder.appName("Transform_customers").config(
        "spark.jars",
        r"C:\jdbc\mysql-connector-j-9.7.0.jar"
    ).getOrCreate()

df = spark.read.jdbc(
    url=DB_URL,
    table="customers",
    properties=DB_PROPERTIES
)

logger.info(f"Show data {df.show()}")

df.select([count(when(col(c).isNull(),c)).alias(c) for c in df.columns]).show()
logger.info(f"Show Null counts")

df = df.withColumn("effective_to",when(col("effective_to").isNull(), current_date()).otherwise(col("effective_to")))

logger.info(f"Filling Null Vlaues")
logger.info(f"Show Data Without Null Values {df.show()}")

logger.info(f"Count rows {df.count()}")

df = df.filter(df.signup_date <= current_date())
logger.info("Validating signup date")

df = df.filter(col("effective_from") <= col("effective_to"))
logger.info("Validating effective from date")

df = df.withColumn("region",upper(col("region")))
logger.info("Uppercase Region")

df.write.jdbc(
    url=DB_URL,
    table="customers_clean",
    mode="overwrite",
    properties=DB_PROPERTIES
)