from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from config.config import DB_URL, DB_PROPERTIES

spark = SparkSession.builder.appName("Load_products").config(
        "spark.jars",
        r"C:\jdbc\mysql-connector-j-9.7.0.jar"
    ).getOrCreate()

df = spark.read.csv("products.csv", header=True, inferSchema=True)
df.show()

duplicate_count=(df.count()-df.distinct().count())
print(duplicate_count)

df.select([count(when(col(c).isNull(),c)).alias(c) for c in df.columns]).show()

# Write to MySQL
df.write.jdbc(
    url=DB_URL,
    table="products",
    mode="append",
    properties=DB_PROPERTIES
)

print("Products loaded successfully!")

spark.stop()