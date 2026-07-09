from config.db_con_config import DB_URL, DB_PROPERTIES
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import logging

spark = SparkSession.builder.appName("ORDERS_ING").config(
        "spark.jars.packages",
        "org.postgresql:postgresql:42.7.3"
    ).getOrCreate()

api_ord_df = spark.read.json("data/raw/api_orders.json")

api_ord_df.show()

logging.basicConfig(
    filename="log/order_ingestion.log",
    level=logging.INFO,
    filemode="a",
    format="%(asctime)s - %(levelname)s - %(message)s"
)

#Validate schema
api_ord_df.printSchema()

#Total row_count
api_ord_df.count()

#Identify Duplicates row:
duplicate_row_count = api_ord_df.count() - api_ord_df.distinct().count()

#Identify Null value in every columns:
null_count = api_ord_df.select([
    F.sum(F.col(c).isNull().cast("int")).alias(c)
    for c in api_ord_df.columns
])

null_count.show()

#Negative value in Quantity:
negative_df = api_ord_df.filter(F.col("quantity") < 0)
negative_df.show()

logging.info("Ingestion Started")
logging.info(f"Orders Read : {api_ord_df.count()}")
logging.info(f"Inserted : {api_ord_df.count()}")
logging.info("Ingestion Completed")
#Write Data to Table
api_ord_df.write.jdbc(url=DB_URL, table="raw_orders", mode="overwrite", properties=DB_PROPERTIES)
