import pandas as pd

from ingestion.config import config
from ingestion.database import engine
from ingestion.logger import logger


customers_df = pd.read_csv(config["paths"]["customers"])

logger.info(f"Loaded {len(customers_df)} customers.")

print(customers_df.count())
