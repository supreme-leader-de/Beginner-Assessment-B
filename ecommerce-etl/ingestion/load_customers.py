from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from config.config import DB_URL, DB_PROPERTIES


spark = SparkSession.builder.appName("Load_customers").config(
        "spark.jars",
        r"C:\jdbc\mysql-connector-j-9.7.0.jar"
    ).getOrCreate()

df = spark.read.csv("customers.csv", header=True, inferSchema=True)
df.show()
duplicate_count=(df.count()-df.distinct().count())
print(duplicate_count)
df = df.dropDuplicates(["customer_id"])



df.select([count(when(col(c).isNull(),c)).alias(c) for c in df.columns]).show()

df = df.withColumn("effective_to",when(col("effective_to").isNull(), current_date()).otherwise(col("effective_to")))
df.show()

df.write.jdbc(
    url=DB_URL,
    table="customers",
    mode="append",
    properties=DB_PROPERTIES
)