from spark_jobs.spark_session import spark
from ingestion.config import config
from ingestion.logger import logger
from pyspark.sql import functions as F 

db = config["database"]

jdbc_url = (
    f"jdbc:mysql://{db['host']}:{db['port']}/{db['database']}"
)

properties = {
    "user": db["user"],
    "password": db["password"],
    "driver": "com.mysql.cj.jdbc.Driver"
}

# reading all the tables

orders_df = spark.read.jdbc(
    url=jdbc_url,
    table="orders_raw",
    properties=properties
)

customers_df = spark.read.jdbc(
    url=jdbc_url,
    table="customers_raw",
    properties=properties
)

products_df = spark.read.jdbc(
    url=jdbc_url,
    table="products_raw",
    properties=properties
)

orders_df.printSchema()
customers_df.printSchema()
products_df.printSchema()

orders_df.show(5)
customers_df.show(5)
products_df.show(5)

logger.info(f"Orders: {orders_df.count()}")
logger.info(f"Customers: {customers_df.count()}")
logger.info(f"Products: {products_df.count()}")

# Dropping exact duplicates if any
# helper function for removing exact duplicate records
def remove_exact_duplicates(df):
    # Remove completely identical rows
    before = df.count()
    #  Using dropDuplicates() and cache/persist the result
    # Using .cache() prevents re-computing the dropDuplicates operation
    cleaned_df = df.dropDuplicates().cache()
    after = cleaned_df.count()
    logger.info(f"Duplicate Count: {before-after}")
    print(f"Removed {before-after} duplicate records.")
    logger.info(f"Duplicates Removed: {before-after}")
    return cleaned_df


orders_df = remove_exact_duplicates(orders_df)
customers_df = remove_exact_duplicates(customers_df)
products_df = remove_exact_duplicates(products_df)


# dropping key duplicates
orders_df = orders_df.dropDuplicates(["order_id"])
products_df = products_df.dropDuplicates(["product_id"])


customers_df = customers_df.dropDuplicates([
    "customer_id",
    "effective_from"
]) # only customer_id  would destroy scd type 2 history


# Null count
for df_name, df in {
    "Orders": orders_df,
    "Customers": customers_df,
    "Products": products_df
}.items():

    print(df_name)

    df.select([
        F.count(
            F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), c)
        ).alias(c)
        for c in df.columns
    ]).show()

# dropping nulls if any
orders_df = orders_df.dropna(
    subset=["order_id", "customer_id", "product_id", "quantity"]
)

products_df = products_df.dropna(
    subset=["product_id", "product_name", "price"]
)

customers_df = customers_df.dropna(
    subset=["customer_id", "name", "region"]
)

dim_customer = customers_df.select(
    "customer_id",
    "name",
    "region",
    "signup_date",
    "is_current",
    "effective_from",
    "effective_to"
)

dim_product = products_df.select(
    "product_id",
    "product_name",
    "category",
    "price"
)

fact_sales = (
    orders_df
    .join(
        products_df.select("product_id", "price"),
        "product_id",
        "left"
    )
)
# total amount
fact_sales = fact_sales.withColumn(
    "total_amount",
    F.col("quantity") * F.col("price")
)

# adding dates column to fact table
fact_sales = (
    fact_sales
    .withColumn("year", F.year("order_date"))
    .withColumn("month", F.month("order_date"))
    .withColumn("day", F.dayofmonth("order_date"))
)

# final fact table
fact_sales = fact_sales.select(
    "order_id",
    "customer_id",
    "product_id",
    "quantity",
    "price",
    "total_amount",
    "order_date",
    "year",
    "month",
    "day"
)


# saving all 3 tables 
dim_customer.write.jdbc(
    url=jdbc_url,
    table="dim_customer",
    mode="overwrite",
    properties=properties
)

dim_product.write.jdbc(
    url=jdbc_url,
    table="dim_product",
    mode="overwrite",
    properties=properties
)

fact_sales.write.jdbc(
    url=jdbc_url,
    table="fact_sales",
    mode="overwrite",
    properties=properties
)


logger.info(f"Fact Sales: {fact_sales.count()}")

logger.info(f"Dim Customer: {dim_customer.count()}")

logger.info(f"Dim Product: {dim_product.count()}")