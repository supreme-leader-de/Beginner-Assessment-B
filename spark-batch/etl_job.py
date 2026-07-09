from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("ETL_JOB").getOrCreate()

#READ TRANSACTION CSV FILE
trans_df = spark.read.csv("data/raw/transactions.csv", header=True, inferSchema=True)

#FILTER TRANSACTION RECORD FROM TRANSACTION CSV FILE WHICH IS ONLY COMPLETED:
trans_df = trans_df.filter(F.col("status") == 'completed')

#IDENTIFY DUPLICATES AND REMOVE IT
#dupl = trans_df.count() - trans_df.distinct().count()

"""duplicate_row = trans_df.groupBy(trans_df.columns).agg(F.count("*").alias("row_count")).filter(F.col("row_count") > 1)
duplicate_row.show(trans_df.count(), truncate=False)
"""
trans_df = trans_df.drop_duplicates()

#DATA VALIDATIONS
#IDENTIFY NULL VALUE IN EVERY COLUMN
null_count = trans_df.select([
    F.sum(F.col(c).isNull().cast("int")).alias(c)
    for c in trans_df.columns
])

#ENRICHMENT FILL NULL WITH ONLINE IN CHANNEL BEACUSE NULL ONLY IDENTIFY THERE
trans_df = trans_df.fillna({"channel": "online"})

#IDENTIFY NEGATIVE VALUE IN AMOUNT
trans_df1 = trans_df.filter(F.col("amount") < 0)

#COVERT DATE IN PARTICULAR FORMATE
trans_df = trans_df.withColumn(
    "transaction_date",
    F.coalesce(
        F.try_to_date("transaction_date", "dd-MM-yyyy"),
        F.try_to_date("transaction_date", "yyyy/MM/dd"),
        F.try_to_date("transaction_date", "yyyy-MM-dd")
    )
)

trans_df = trans_df.withColumn(
    "transaction_date",
    F.date_format(F.col("transaction_date"), "yyyy-MM-dd")
)

trans_df.show(5)

#WRTIE PARQUET BASED ON PARTITION BY TRANSACTION_DATE
trans_df.write.mode("overwrite").partitionBy("transaction_date").parquet("output/")


