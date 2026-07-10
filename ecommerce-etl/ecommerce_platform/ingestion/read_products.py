import pandas as pd

from ingestion.config import config
from ingestion.database import engine
from ingestion.logger import logger


def load_products():
    products_df = pd.read_csv(config["paths"]["products"])

    logger.info(f"Loaded {len(products_df)} products.")

    products_df.to_sql(
        "products_raw",
        engine,
        if_exists="append",
        index=False
    )

    logger.info("Products inserted.")