import random
from datetime import datetime, timedelta
import mysql.connector
from config.config import *

connection = mysql.connector.connect(
    host=HOST,
    port=PORT,
    user=USER,
    password=PASSWORD,
    database=DATABASE
)

cursor = connection.cursor()

with open("schema.sql", "r") as file:
    sql_script = file.read()

# Split SQL statements by semicolon
statements = sql_script.split(";")

for statement in statements:
    statement = statement.strip()
    if statement:
        cursor.execute(statement)

connection.commit()

print("Schema Created Successfully")


customers = 1000
products = 200
orders = 5000

print("-- Customers")
for i in range(1, customers+1):
    cursor.execute(
        "INSERT INTO customers VALUES (%s,%s,%s,%s)",
        (  i,
            f"Customer{i}",
            random.choice(["North","South","East","West"]),
            f"2025-01-{random.randint(1,28):02d}" ))

print("\n-- Products")
for i in range(1, products + 1):
    cursor.execute("INSERT INTO products VALUES (%s,%s,%s,%s)",
        (  i,
            f"Product{i}",
            random.choice(["Electronics","Clothing","Home"]),
            random.randint(10,2000) ))
    
print("\n-- Orders")
for i in range(1, orders + 1):
    order_date = datetime(2026, 1, 1) + timedelta(days=random.randint(0, 60))
    cursor.execute("INSERT INTO orders VALUES (%s,%s,%s,%s,%s)",
        (  i,
            random.randint(1,1000),
            order_date.date(),
            random.randint(1,200),
            random.randint(1,5) ))

connection.commit()

print("Data Inserted Successfully!")

cursor.close()
connection.close()