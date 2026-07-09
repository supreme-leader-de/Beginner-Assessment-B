import logging
from pyspark.sql import SparkSession

logging.basicConfig(
    filename="log/etl_pipeline.log",
    level=logging.INFO,
    filemode="a",          # append mode
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logging.info("SQL KPI Job Started")

spark = (
    SparkSession.builder
    .appName("SQL_KPIS")
    .getOrCreate()
)

# Read Analytics Layer
analytics_orders = spark.read.parquet("data/processed/analytics_orders")
logging.info(f"Analytics Orders Read : {analytics_orders.count()}")

# Create Temp View
analytics_orders.createOrReplaceTempView("analytics_orders")
logging.info("Temp View Created : analytics_orders")

# Total Orders
logging.info("Executing Total Orders KPI")
spark.sql("""
SELECT
    SUM(total_orders) AS total_orders
FROM analytics_orders
""").show()

# Total Revenue
logging.info("Executing Total Revenue KPI")
spark.sql("""
SELECT
    SUM(total_sales) AS total_revenue
FROM analytics_orders
""").show()

# Monthly Sales
logging.info("Executing Monthly Sales KPI")
spark.sql("""
SELECT
    order_year,
    order_month,
    SUM(total_sales) AS monthly_sales
FROM analytics_orders
GROUP BY
    order_year,
    order_month
ORDER BY
    order_year,
    order_month
""").show()

# Average Order Value
logging.info("Executing Average Order Value KPI")
spark.sql("""
SELECT
    ROUND(AVG(average_order_value),2) AS average_order_value
FROM analytics_orders
""").show()

# Revenue by Category
logging.info("Executing Revenue by Category KPI")
spark.sql("""
SELECT
    category,
    SUM(total_sales) AS revenue
FROM analytics_orders
GROUP BY category
ORDER BY revenue DESC
""").show()

# Top Categories
logging.info("Executing Top Categories KPI")
spark.sql("""
SELECT
    category,
    SUM(total_sales) AS revenue
FROM analytics_orders
GROUP BY category
ORDER BY revenue DESC
LIMIT 5
""").show()

logging.info("SQL KPI Job Completed")

spark.stop()