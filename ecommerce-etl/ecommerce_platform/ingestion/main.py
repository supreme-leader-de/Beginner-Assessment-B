from ingestion.read_orders import load_orders
from ingestion.read_customers import load_customers
from ingestion.read_products import load_products

load_orders()
load_customers()
load_products()

print("Ingestion completed successfully.")