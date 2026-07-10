from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = SparkSession.builder.appName("etl_job").getOrCreate()

df = spark.read.csv("spark-batch/transactions.csv", header=True, inferSchema=True)
# df.show()

df = df.filter(col("status") != "failed")
# df.show()

df = df.dropDuplicates()
# df.show()

df.write \
    .mode("overwrite") \
    .partitionBy("transaction_date") \
    .parquet("transactions")

print("ETL Job Completed Successfully!")

spark.stop()