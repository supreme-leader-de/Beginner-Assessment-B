from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import logging

spark = SparkSession.builder.appName("LOG-ETL").getOrCreate()

#Log file config
logging.basicConfig(
    filename="../log/process.log",
    level=logging.INFO, 
    filemode="w",
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logging.info("LOG_PROCESSING START:")

logging.info("READ APP_LOGS.JSON FROM DATA")
log_df = spark.read.json("../data/app_logs.json")
logging.info("CONVERT JSON FILE TO DF")

#log_df.show()
logging.info(f"ROWS IN LOG_DF: {log_df.count()}")

#log_df.printSchema()
logging.info("Schema Validation: CHECKED")

log_df = log_df.withColumn(
    "timestamp",
    F.col("timestamp").cast("timestamp")
)

logging.info("COVERT TIMESTAMP COLUMN STRING TO TIMESTAMP")

logging.info("DATAFRAME PARESED SUCCESSFULLY")

#IDENTIFY NULL VALUE IN DF
null_count = log_df.select([
    F.sum(
        F.when(F.col(c).isNull(), 1).otherwise(0)
    ).alias(c)
    for c in log_df.columns
])

#null_count.show()
logging.info("THERE IS NO NULL VALUE")

#IDENFTIGY DUPLICATE
dupl_row = log_df.count() - log_df.distinct().count()
logging.info(f"DUPLICATE_COUNT: {dupl_row}")

#EXTRACT HOURS FROM DF
log_df = log_df.withColumn("hour", F.hour("timestamp"))

#EXTRACT ERROR FROM DF
log_df = log_df.withColumn(
    "is_error", 
    F.when(
        F.col("status_code").between(400 , 599), 1
    ).otherwise(0)
)

#ERROR_RATE_DF WITH CONTAIN AGG DATA
error_rate_report = (
    log_df.groupBy("hour")
    .agg(
        F.count("*").alias("total_requests"),
        F.sum("is_error").alias("total_errors"),
        F.round(
            (F.sum("is_error") / F.count("*")) * 100,
            2
        ).alias("error_rate")
    )
    .withColumn("report_type", F.lit("error_rate"))
    .withColumn("service", F.lit(None).cast("string"))
    .withColumn("error_count", F.lit(None).cast("int"))
    .withColumn("average_response_time", F.lit(None).cast("double"))
)
logging.info("CALCULATE THE ERROR_RATE:")

#TOP FAILLINGS END POINTS
service_report = (
    log_df.filter(F.col("status_code").between(400, 599))
    .groupBy("service")
    .agg(
        F.count("*").alias("error_count")
    )
    .withColumn("report_type", F.lit("top_failing_service"))
    .withColumn("hour", F.lit(None).cast("int"))
    .withColumn("total_requests", F.lit(None).cast("int"))
    .withColumn("total_errors", F.lit(None).cast("int"))
    .withColumn("error_rate", F.lit(None).cast("double"))
    .withColumn("average_response_time", F.lit(None).cast("double"))
)
logging.info("CALCULATING TOP FAILLING END POINTS")

#AVERAGE RESPONSE TIME 
avg_response_report = (
    log_df.agg(
        F.round(
            F.avg("response_time_ms"),
            2
        ).alias("average_response_time")
    )
    .withColumn("report_type", F.lit("average_response_time"))
    .withColumn("hour", F.lit(None).cast("int"))
    .withColumn("total_requests", F.lit(None).cast("int"))
    .withColumn("total_errors", F.lit(None).cast("int"))
    .withColumn("error_rate", F.lit(None).cast("double"))
    .withColumn("service", F.lit(None).cast("string"))
    .withColumn("error_count", F.lit(None).cast("int"))
)
logging.info("CALCULATION AVERAGE RESPONSE TIME")

#MERGE ALL DF:
summary_report = (
    error_rate_report
    .unionByName(service_report)
    .unionByName(avg_response_report)
)
logging.info("MERGINF ALL ERROR_RATE , AVERAGE_RESPONSE_TIME, TOP_FAILLING IN ONE FILE:")

#SAVE THE DF IN CSV:
summary_report.coalesce(1).write.mode("overwrite").option("header", True).csv("../output/summary_report")
logging.info("SAVE THE RECORDS IN CSV")

#SAVE THE DF IN JSON:
summary_report.coalesce(1).write.mode("overwrite").json("../output/error_summary")
logging.info("SAVE THE RECORDS IN JSON")