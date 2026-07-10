from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("ETL")
    .getOrCreate()
)

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("data/raw/transactions.csv")
)

df.show(5)

df.printSchema()

print(df.count())

# remove failed transaction
df = df.filter(df.status == "completed")



# remove duplicate key row
df = df.dropDuplicates(["transaction_id"])

# writing parquet
(
    df.write
    .mode("overwrite")
    .partitionBy("transaction_date")
    .parquet("data/output")
)

print("Success")
spark.stop()