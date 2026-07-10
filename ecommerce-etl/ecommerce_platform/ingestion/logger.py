import logging
from pathlib import Path


from ingestion.config import config
PROJECT_ROOT = Path(__file__).resolve().parent.parent
# Create logs directory if it doesn't exist
log_path = PROJECT_ROOT / config["logging"]["log_file"]
log_path.parent.mkdir(parents=True, exist_ok=True) # exist_ok true means don't raise execption if the path already exists
# parents true means create parent folder if needed

''' print("__file__:", __file__)
print("PROJECT_ROOT:", PROJECT_ROOT)
print("LOG_PATH:", log_path) '''

# Configure logging
logging.basicConfig(
    filename=str(log_path), # log message will be written to log/pipeline.log
    level=getattr(logging, config["logging"]["level"].upper()), # level = INFO , with getattr- it lets us change the logging 
    # by editing config file only
    format="%(asctime)s - %(levelname)s - %(message)s"  # date and time with message
)

# Shared logger object
logger = logging.getLogger("ecommerce_platform")  # creates logger for current module
