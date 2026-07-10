from pyspark.sql import SparkSession
from getpass import getpass
spark = SparkSession.builder \
    .appName("Ecommerce Analytics") \
    .config(
        "spark.jars",
        r"C:\spark\jars\mysql-connector-j-9.7.0.jar"
    )\
    .getOrCreate()

jdbc_url = "jdbc:mysql://localhost:3306/ecommerce"
password = getpass("Password: ")
properties = {
    "user": "root",
    "password": password,
    "driver": "com.mysql.cj.jdbc.Driver"
}

customers_df = spark.read.jdbc(
    url=jdbc_url,
    table="customers",
    properties=properties
)

products_df = spark.read.jdbc(
    url=jdbc_url,
    table="products",
    properties=properties
)

orders_df = spark.read.jdbc(
    url=jdbc_url,
    table="orders",
    properties=properties
)

customers_df.createOrReplaceTempView("customers")
products_df.createOrReplaceTempView("products")
orders_df.createOrReplaceTempView("orders")

print("Monthly Revenue")
spark.sql("""
select
    date_format(o.order_date, 'yyyy-MM') as Order_Month,
    sum(o.quantity * p.price) as Monthly_Revenue 
    from  orders o 
    join products p 
    on o.product_id = p.product_id 
    group by date_format(o.order_date, 'yyyy-MM') 
    order by Order_Month
""").show()

print("Top Selling Products")
spark.sql("""
select 
          p.product_id, 
          p.product_name, 
          sum(o.quantity) as Total_Quantity_Sold  
          from  orders o 
          join products p 
          on o.product_id = p.product_id 
          group by p.product_id , p.product_name 
          order by Total_Quantity_Sold desc 
          limit 10
""").show()

print("Revenue By Region")
spark.sql("""
select  
          c.region ,
          sum(o.quantity * p.price) as Revenue 
          from orders o 
          join customers c 
          on o.customer_id = c.customer_id 
          join products p 
          on o.product_id = p.product_id 
          group by c.region 
""").show()

print("Repeated Customers")
spark.sql("""
select 
        c.customer_id , 
        c.name , count(o.order_id ) as Total_Orders  
        from orders o 
        join customers c 
        on o.customer_id = c.customer_id 
        group by c.customer_id  , c.name 
        having count(o.order_id ) > 1 
        order by Total_Orders desc 
""").show()