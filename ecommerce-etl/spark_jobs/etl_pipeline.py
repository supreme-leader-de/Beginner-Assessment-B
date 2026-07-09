from config.db_con_config import DB_URL, DB_PROPERTIES
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import logging
from pyspark.sql.types import (
    StringType,
    IntegerType,
    LongType,
    DoubleType,
    FloatType,
    ShortType,
    BooleanType
)

spark = (
    SparkSession.builder
    .appName("ETL")
    .config(
        "spark.jars.packages",
        "org.postgresql:postgresql:42.7.3"
    )
    .getOrCreate()
)

logging.basicConfig(
    filename="log/etl_pipeline.log",
    level=logging.INFO,
    filemode="w",
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logging.info("ETL Pipeline Started")

orders_df = spark.read.jdbc(
    url=DB_URL,
    table="raw_orders",
    properties=DB_PROPERTIES
)

cust_df = spark.read.jdbc(
    url=DB_URL,
    table="customers_order",
    properties=DB_PROPERTIES
)

product_df = spark.read.jdbc(
    url=DB_URL,
    table="products",
    properties=DB_PROPERTIES
)
logging.info(f"Orders Read : {orders_df.count()}")
logging.info(f"Customers Read : {cust_df.count()}")
logging.info(f"Products Read : {product_df.count()}")

#Identify duplicates and drop it:
def remove_duplicates(df, df_name):

    total_rows = df.count()
    duplicate_count = total_rows - df.distinct().count()

    logging.info(f"{df_name} Duplicate Rows : {duplicate_count}")

    if duplicate_count > 0:
        df = df.dropDuplicates()
        logging.info(f"{df_name} Duplicates Removed")
    else:
        logging.info(f"{df_name} No Duplicate Rows Found")

    return df

orders_df = remove_duplicates(orders_df, "Orders")
cust_df = remove_duplicates(cust_df, "Customers")
product_df = remove_duplicates(product_df, "Products")

#Enrichment: Identify Null and replace it:
def handle_nulls(df):

    for field in df.schema.fields:

        col_name = field.name
        data_type = field.dataType

        if isinstance(data_type, StringType):
            df = df.fillna({col_name: "Default"})

        elif isinstance(data_type, (IntegerType, LongType, ShortType)):
            df = df.fillna({col_name: 0})

        elif isinstance(data_type, (DoubleType, FloatType)):
            df = df.fillna({col_name: 0.0})

        elif isinstance(data_type, BooleanType):
            df = df.fillna({col_name: False})

    return df

orders_df = handle_nulls(orders_df)
cust_df = handle_nulls(cust_df)
product_df = handle_nulls(product_df)
logging.info("Null Handling Completed")

orders_df = (
    orders_df
    .withColumn("order_date", F.to_date("order_date", "yyyy-MM-dd"))
)

cust_df = (
    cust_df
    .withColumn("signup_date", F.to_date("signup_date", "yyyy-MM-dd"))
    .withColumn("effective_from", F.to_date("effective_from", "yyyy-MM-dd"))
    .withColumn("effective_to", F.to_date("effective_to", "yyyy-MM-dd"))
)
logging.info("Date Conversion Completed")

#CREATE FACT ORDERS
fact_orders = (
    orders_df
    .join(cust_df, on="customer_id", how="inner")
    .join(product_df, on="product_id", how="inner")
)
logging.info(f"Fact Orders Created : {fact_orders.count()} rows")

# TOTAL PRICE
fact_orders = fact_orders.withColumn(
    "total_price",
    F.col("quantity") * F.col("price")
)

#ORDER MONTH
fact_orders = fact_orders.withColumn(
    "order_month",
    F.month("order_date")
)

#ORDER_YEAR
fact_orders = fact_orders.withColumn(
    "order_year",
    F.year("order_date")
)

#HIGH VALUE ORDER
fact_orders = fact_orders.withColumn(
    "high_value_order",
    F.when(F.col("total_price") >= 1000, "Yes")
    .otherwise("No")
)

#QUANTITY CATEGORY
fact_orders = fact_orders.withColumn(
    "quantity_category",
    F.when(F.col("quantity") >= 10, "Bulk")
    .otherwise("Normal")
)

#PRICE CATEGORY
fact_orders = fact_orders.withColumn(
    "price_category",
    F.when(F.col("price") >= 1000, "Expensive")
    .otherwise("Affordable")
)

#TOTAL QUANTITY PER ORDERS
window_spec = Window.partitionBy("order_id")

fact_orders = fact_orders.withColumn(
    "total_quantity",
    F.sum("quantity").over(window_spec)
)

#ORDER VALUE BY PER CATEGORY
fact_orders = fact_orders.withColumn(
    "order_value_category",
    F.when(F.col("total_price") >= 5000, "Premium")
    .when(F.col("total_price") >= 1000, "Standard")
    .otherwise("Basic")
)
logging.info("Feature Engineering Completed")

monthly_sales = (
    fact_orders
    .groupBy("order_year", "order_month")
    .agg(
        F.sum("total_price").alias("total_sales"),
        F.countDistinct("order_id").alias("total_orders")
    )
)

product_sales = (
    fact_orders
    .groupBy("product_id", "product_name")
    .agg(
        F.sum("quantity").alias("total_quantity"),
        F.sum("total_price").alias("total_sales")
    )
)

category_sales = (
    fact_orders
    .groupBy("category")
    .agg(
        F.sum("total_price").alias("total_sales")
    )
)

customer_sales = (
    fact_orders
    .groupBy("customer_id", "name")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("total_price").alias("total_spent")
    )
)

analytics_orders = (
    fact_orders
    .groupBy(
        "order_year",
        "order_month",
        "category"
    )
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("quantity").alias("total_quantity"),
        F.sum("total_price").alias("total_sales"),
        F.avg("total_price").alias("average_order_value")
    )
)
logging.info(f"Analytics Orders Created : {analytics_orders.count()} rows")

analytics_orders.write \
    .mode("overwrite") \
    .parquet("data/processed/analytics_orders")
logging.info("Analytics Orders written to Parquet")

analytics_orders.write.jdbc(
    url=DB_URL,
    table="analytics_orders",
    mode="overwrite",
    properties=DB_PROPERTIES
)
logging.info("Analytics Orders written to PostgreSQL")
logging.info(f"Rows Written : {analytics_orders.count()}")
logging.info("ETL Pipeline Completed Successfully")

