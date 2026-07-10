import random
from datetime import datetime, timedelta

NUM_CUSTOMERS = 1000
NUM_PRODUCTS = 200
NUM_ORDERS = 5000

regions = ["North", "South", "East", "West"]
categories = ["Electronics", "Clothing", "Home", "Books", "Sports"]

def random_date(start, end):
    return (start + timedelta(days=random.randint(0, (end-start).days))).strftime("%Y-%m-%d")

with open("data.sql", "w") as f:

    # Customers
    for i in range(1, NUM_CUSTOMERS + 1):
        signup = random_date(datetime(2025,1,1), datetime(2025,12,31))
        f.write(
            f"INSERT INTO customers VALUES "
            f"({i},'Customer{i}','{random.choice(regions)}','{signup}');\n"
        )

    f.write("\n")

    # Products
    for i in range(1, NUM_PRODUCTS + 1):
        price = round(random.uniform(50,3000),2)
        f.write(
            f"INSERT INTO products VALUES "
            f"({i},'Product{i}','{random.choice(categories)}',{price});\n"
        )

    f.write("\n")

    # Orders
    for i in range(1, NUM_ORDERS + 1):
        order_date = random_date(datetime(2026,1,1), datetime(2026,12,31))
        f.write(
            f"INSERT INTO orders VALUES "
            f"({i},{random.randint(1,NUM_CUSTOMERS)},"
            f"'{order_date}',{random.randint(1,NUM_PRODUCTS)},"
            f"{random.randint(1,5)});\n"
        )

print("data.sql generated successfully!")