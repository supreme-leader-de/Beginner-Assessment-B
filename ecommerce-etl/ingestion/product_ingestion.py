from config.db_con_config import DB_URL, DB_PROPERTIES
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import logging

spark = (
    SparkSession.builder
    .appName("PRODUCT_INGESTION")
    .config(
        "spark.jars.packages",
        "org.postgresql:postgresql:42.7.3"
    )
    .getOrCreate()
)

# Read Products CSV
prod_df = spark.read.csv(
    "data/raw/products.csv",
    header=True,
    inferSchema=True
)

prod_df.show(5, truncate=False)

logging.basicConfig(
    filename="log/products_ingestion.log",   # script ke hisab se naam change karna
    level=logging.INFO,
    filemode="a",
    format="%(asctime)s - %(levelname)s - %(message)s"
)

prod_df.printSchema()


# Total Rows
total_rows = prod_df.count()
print(f"\nTotal Rows : {total_rows}")

# Duplicate Rows

duplicate_rows = total_rows - prod_df.distinct().count()
print(f"Duplicate Rows : {duplicate_rows}")


# Null Count
null_count = prod_df.select([
    F.sum(F.col(col).isNull().cast("int")).alias(col)
    for col in prod_df.columns
])

null_count.show()


# Invalid Product ID
invalid_product_id = prod_df.filter(
    (F.col("product_id").isNull()) |
    (F.col("product_id") <= 0)
)

# Invalid Price
invalid_price = prod_df.filter(
    (F.col("price").isNull()) |
    (F.col("price") <= 0)
)

# Empty Product Name
invalid_product_name = prod_df.filter(
    F.col("product_name").isNull() |
    (F.trim(F.col("product_name")) == "")
)

# Empty Category
invalid_category = prod_df.filter(
    F.col("category").isNull() |
    (F.trim(F.col("category")) == "")
)


print("Invalid Product IDs :", invalid_product_id.count())
print("Invalid Prices      :", invalid_price.count())
print("Empty Product Names :", invalid_product_name.count())
print("Empty Categories    :", invalid_category.count())

prod_df.write.jdbc(
    url=DB_URL,
    table="products",
    mode="overwrite",
    properties=DB_PROPERTIES
)

print("\nProducts loaded successfully into PostgreSQL.")

logging.info("Product Ingestion Started")
logging.info(f"Products Read : {prod_df.count()}")
logging.info(f"Rows Inserted : {prod_df.count()}")
logging.info("Product Ingestion Completed")

spark.stop()