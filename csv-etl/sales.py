from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import logging

logging.basicConfig(
    filename="etl_log.txt",
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

spark = SparkSession.builder.appName("Cleand_Sales").getOrCreate()

spark.conf.set("spark.sql.ansi.enabled", "false")

df = spark.read.csv("csv-etl/vendor_sales.csv", header=True, inferSchema=True)
logging.info("Reading CSV")

df.show()
logging.info("Show DF")

print(df.count())
logging.info("Number of rows")

# - Remove duplicates =>

duplicate_count=(df.count()-df.distinct().count())
print(duplicate_count)
logging.info("Number Of Duplicate")

duplicates = df.groupBy(df.columns).agg(count("*").alias("count")).filter("count>1")
duplicates.show()
logging.info("Show duplicate rows")

df = df.dropDuplicates()
print(df.count())
logging.info("Number of rows after dropping duplicate")

#- Standardize date format (YYYY-MM-DD) =>

df = df.withColumn(
    "Order_date",
    coalesce(
        to_date(col("order_date"), "yyyy-MM-dd"),
        to_date(col("order_date"), "MM/dd/yyyy"),
        to_date(col("order_date"), "yyyy/MM/dd"),
        to_date(col("order_date"), "dd/MM/yyyy"),
        to_date(col("order_date"), "dd-MM-yyyy")
    )
)
df = df.withColumn("order_date",date_format(col("order_date"),"yyyy-mm-dd"))
logging.info("Date Formatting")

df.show()
logging.info("Shoe DF with formattted data")

#- Normalize country column =>

df.select("country").distinct().show()
logging.info("Show distinct counry name")

df = df.withColumn("country",when(trim(col("country")).isin("United States","US","USA","U.S."),"USA"))
df.show()
logging.info("Show data with normalized country")

#- Fill missing amounts with 0 =>

print(df.columns)
logging.info("print column names")

df.select([count(when(col(c).isNull(),c)).alias(c) for c in df.columns]).show()
logging.info("Null count")

df = df.fillna({"amount":0})
logging.info("Filling null values")

df.show()
logging.info("Show DF")

# - Output cleaned_sales.csv

df.write.csv("cleaned_sales", header=True)
logging.info("Save cleaned csv file")
