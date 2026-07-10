from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from config.config import DB_URL, DB_PROPERTIES


spark = SparkSession.builder.appName("Load_orders").config(
        "spark.jars",
        r"C:\jdbc\mysql-connector-j-9.7.0.jar"
    ).getOrCreate()

df = spark.read.json("api_orders.json")
df.show()

duplicate_count=(df.count()-df.distinct().count())
print(duplicate_count)

df.select([count(when(col(c).isNull(),c)).alias(c) for c in df.columns]).show()
df = df.dropDuplicates(["order_id"])


df.write.jdbc(
    url=DB_URL,
    table="orders",
    mode="append",
    properties=DB_PROPERTIES
)