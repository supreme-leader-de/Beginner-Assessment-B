import pandas as pd

from ingestion.config import config
from ingestion.database import engine
from ingestion.logger import logger


def load_customers():
    customers_df = pd.read_csv(config["paths"]["customers"])

    logger.info(f"Loaded {len(customers_df)} customers.")
    print(len(customers_df))
    customers_df.to_sql(
        "customers_raw",
        engine,
        if_exists="append",
        index=False
    )

    logger.info("Customers inserted.")
