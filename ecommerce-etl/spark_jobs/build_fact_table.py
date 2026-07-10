from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from config.config import DB_URL, DB_PROPERTIES
from utils.logger import logger

spark = SparkSession.builder.appName("Build_Fact_Table").config(
        "spark.jars",
        r"C:\jdbc\mysql-connector-j-9.7.0.jar"
    ).getOrCreate()

customers_df = spark.read.jdbc(
    url=DB_URL,
    table="customers_clean",
    properties=DB_PROPERTIES
)

products_df = spark.read.jdbc(
    url=DB_URL,
    table="products_clean",
    properties=DB_PROPERTIES
)

orders_df = spark.read.jdbc(
    url=DB_URL,
    table="orders_clean",
    properties=DB_PROPERTIES
)

## Join Orders with Customers
orders_customers = orders_df.join(
    customers_df,
    on="customer_id",
    how="inner"
)

## Join Products
fact_df = orders_customers.join(
    products_df,
    on="product_id",
    how="inner"
)

## Total Price
fact_df = fact_df.withColumn(
    "total_sales",
    col("price") * col("quantity")
)

fact_df = fact_df.select(
    "order_id",
    "order_date",
    "customer_id",
    "product_id",
    "quantity",
    "price",
    "total_sales"
)

# Write fact table
fact_df.write.jdbc(
    url=DB_URL,
    table="fact_sales",
    mode="overwrite",
    properties=DB_PROPERTIES
)