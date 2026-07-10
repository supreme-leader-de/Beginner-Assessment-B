import logging
import os

# Create logs directory if it doesn't exist (optional)
os.makedirs("logs", exist_ok=True)

logging.basicConfig(
    filename="logs/ecommerce_etl_log.txt",
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)