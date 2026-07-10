from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import json

spark = SparkSession.builder.appName("Log Monitoring Project").getOrCreate()

# Read JSON Logs
log_df = spark.read.json(r"C:\Users\abhay\Desktop\Beginner-Assessment-B\log-monitoring\data\app_logs.json")
log_df.show(truncate=False)

log_df.printSchema()

log_df = log_df.withColumn("timestamp",col("timestamp").cast("timestamp"))

dupl_row = log_df.count() - log_df.distinct().count()
print(dupl_row)

# Error Flag(HTTP Status >= 400)
log_df = log_df.withColumn("is_error",when(col("status_code") >= 400, 1).otherwise(0))

log_df = log_df.withColumn("hour",hour("timestamp"))
log_df.show()

# 1. Error Rate Per Hour
error_rate_df = (log_df.groupBy("hour").agg(
        count("*").alias("total_requests"),
        count(when(col("is_error") == 1, True)).alias("error_requests"))
        .withColumn("error_rate_percent",round(
            (col("error_requests") / col("total_requests")) * 100,
            2 )))

print("\nError Rate Per Hour")
error_rate_df.show()

# 2. Top failing endpoint
top_failures_df = (log_df.filter(col("is_error") == 1)
    .groupBy("service").count()
    .withColumnRenamed("count", "error_count")
    .orderBy(col("error_count").desc()) )

print("\nTop Failing Services")
top_failures_df.show()

# 3. Average Response Time
avg_response = (log_df.agg(round(avg("response_time_ms"), 2)
        .alias("average_response_time_ms")) )

print("\nAverage Response Time")
avg_response.show()

# Save CSV Report
error_rate_df.coalesce(1).write \
    .mode("overwrite") \
    .option("header", True) \
    .csv("../output/summary_report")


# Create JSON Summary
average_response = avg_response.collect()[0]["average_response_time_ms"]
total_requests = log_df.count()
total_errors = log_df.filter(col("is_error") == 1).count()
top_services = [row.asDict()for row in top_failures_df.collect()]

summary = {
    "average_response_time_ms": average_response,
    "total_requests": total_requests,
    "total_errors": total_errors,
    "top_failing_services": top_services
}

with open("../output/error_summary.json", "w") as file:
    json.dump(summary, file, indent=4)

print("\nReports Generated Successfully")

spark.stop()