import json
import pandas as pd

from ingestion.config import config
from ingestion.database import engine
from ingestion.logger import logger

def load_orders():
    with open(config["paths"]["orders"], "r") as file:
        orders = json.load(file)

    # creating df
    orders_df = pd.DataFrame(orders)
    logger.info(f"Loaded {len(orders_df)} orders from JSON")

    orders_df.to_sql(
        name = "orders_raw",
        con = engine,
        if_exists= "append",
        index = False

    )

    logger.info("Orders inserted into orders_raw")