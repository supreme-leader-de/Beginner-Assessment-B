from pyspark.sql import SparkSession
from config.config import DB_URL, DB_PROPERTIES

spark = SparkSession.builder.appName("Analytics Layer").config(
        "spark.jars",
        r"C:\jdbc\mysql-connector-j-9.7.0.jar"
    ).getOrCreate()

fact_df = spark.read.jdbc(
    url=DB_URL,
    table="fact_sales",
    properties=DB_PROPERTIES
)

## Create Spark SQL View
fact_df.createOrReplaceTempView("fact_sales")

total_revenue = spark.sql("""
SELECT SUM(total_sales) AS Total_Revenue FROM fact_sales
""")
total_revenue.show()


total_orders = spark.sql("""
SELECT COUNT(*) AS Total_Orders FROM fact_sales
""")
total_orders.show()


avg_order = spark.sql("""
SELECT ROUND(AVG(total_sales),2) AS Average_Order_Value FROM fact_sales
""")
avg_order.show()

daily_sales = spark.sql("""
SELECT order_date, SUM(total_sales) AS Revenue FROM fact_sales GROUP BY order_date ORDER BY order_date
""")
daily_sales.show()

top_product = spark.sql("""
SELECT product_id,SUM(quantity) AS Quantity_Sold FROM fact_sales GROUP BY product_id ORDER BY Quantity_Sold DESC LIMIT 10
""")
top_product.show()

monthly_sales = spark.sql("""
SELECT YEAR(order_date) AS Year, MONTH(order_date) AS Month, SUM(total_sales) Revenue FROM fact_sales GROUP BY YEAR(order_date), MONTH(order_date) ORDER BY Year,Month
""")

monthly_sales.show()