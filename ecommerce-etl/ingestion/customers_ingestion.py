from config.db_con_config import DB_URL, DB_PROPERTIES
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import logging


spark = SparkSession.builder.appName("CUST_ING").config(
        "spark.jars.packages",
        "org.postgresql:postgresql:42.7.3"
    ).getOrCreate()

cust_df = spark.read.csv("data/raw/customers.csv", header=True, inferSchema=True)

cust_df.show()

logging.basicConfig(
    filename="log/customers_ingestion.log",   # script ke hisab se naam change karna
    level=logging.INFO,
    filemode="a",
    format="%(asctime)s - %(levelname)s - %(message)s"
)

#Validate schema
cust_df.printSchema()

# Duplicate customers
duplicate_row_count = cust_df.count() - cust_df.distinct().count()

# Null values
null_count = cust_df.select([
    F.sum(F.col(c).isNull().cast("int")).alias(c)
    for c in cust_df.columns
])

# Invalid customer_id
invalid_customer = cust_df.filter(F.col("customer_id") <= 0)

# Invalid region
invalid_region = cust_df.filter(
    ~F.col("region").isin("North", "South", "East", "West", "Central")
)

# Current records should not have effective_to
invalid_current = cust_df.filter(
    (F.col("is_current") == True) &
    (F.col("effective_to").isNotNull())
)

#Write Data to Table
cust_df.write.jdbc(url=DB_URL, table="customers_order", mode="overwrite", properties=DB_PROPERTIES)

logging.info("Customer Ingestion Started")
logging.info(f"Customers Read : {cust_df.count()}")
logging.info(f"Rows Inserted : {cust_df.count()}")
logging.info("Customer Ingestion Completed")

spark.stop()
