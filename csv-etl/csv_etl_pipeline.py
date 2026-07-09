from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import logging

spark = SparkSession.builder.appName("CSV_ETL").getOrCreate()

df = spark.read.csv("../csv-etl/data/vendor_sales.csv", header=True, inferSchema=True)

#Identify Duplicates:
duplicate_row_count = df.count() - df.distinct().count()

duplicate_row = df.groupBy(df.columns).agg(F.count("*").alias("row_count")).filter(F.col("row_count") > 1)
duplicate_row.show(df.count(), truncate=False)

#Log file config
logging.basicConfig(
    filename="../csv-etl/log/etl_log.txt",
    level=logging.INFO,
    filemode="w",
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logging.info("ETL Job Started")

logging.info(f"Rows Read: {df.count()}")
logging.info(f"Duplicate Rows Found: {duplicate_row_count}")

logging.info("Removing duplicate rows...")
#Drop Duplicates
df = df.dropDuplicates()

logging.info("Duplicates removed successfully")
logging.info(f"After removing duplicates row count: {df.count()}")

df = df.withColumn(
    "order_date",
    F.coalesce(
        F.try_to_date("order_date", "dd-MM-yyyy"),
        F.try_to_date("order_date", "yyyy/MM/dd"),
        F.try_to_date("order_date", "yyyy-MM-dd")
    )
)

df = df.withColumn(
    "order_date",
    F.date_format(F.col("order_date"), "yyyy-MM-dd")
)
df.show()

logging.info(f"Standardizing dates: {df.show(5)}")

df.select("country").distinct().show(truncate=False)
df = df.withColumn(
    "country",
    F.when(F.col("country").isin("United States","US", "USA", "U.S."), "United States")
    .otherwise(F.col("country"))
)

logging.info(f"Normalizing country column: {df.show(5)}")
null_count = df.select([
    F.sum(F.col(c).isNull().cast("int")).alias(c)
    for c in df.columns
])

null_count.show()

null_dict = null_count.collect()[0].asDict()

df = df.fillna({"amount": 0})
for column, count in null_dict.items():
    logging.info(f"Null values in {column}: {count}")
logging.info("Filling missing amounts with 0")

logging.info(f"Rows Written: {df.count()}")

logging.info("Output saved to output/cleaned_sales.csv")
df.write.mode("overwrite").option("header", True).csv("output/cleaned_sales")
logging.info("ETL Job Completed Successfully")


