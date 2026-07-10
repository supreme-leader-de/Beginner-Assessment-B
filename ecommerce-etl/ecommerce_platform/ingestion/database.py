from sqlalchemy import create_engine
from sqlalchemy.exc import SQLAlchemyError

from ingestion.config import config
from ingestion.logger import logger

db = config["database"]

DATABASE_URL = (
    f"mysql+pymysql://{db['user']}:{db['password']}"
    f"@{db['host']}:{db['port']}/{db['database']}"
)

try:
    engine = create_engine(DATABASE_URL)

    # Test connection
    with engine.connect() as conn:
        logger.info("Database connection established successfully.")

except SQLAlchemyError as e:
    logger.error(f"Database connection failed: {e}")
    raise