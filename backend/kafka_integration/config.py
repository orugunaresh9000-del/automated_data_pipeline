
import math
import os
from dotenv import load_dotenv

from backend.paths import DATA_DIR, PROJECT_ROOT


load_dotenv(PROJECT_ROOT / ".env")

# Kafka connection settings
KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

# Kafka topics
PRODUCT_TOPIC = "product_data"
SIMULATED_TOPIC = "simulated_product_events"
ERROR_TOPIC = "product_errors"

# Consumer group
CONSUMER_GROUP = "data_pipeline_group"

# MySQL retry settings for Kafka message processing
DB_RETRY_ATTEMPTS = int(os.getenv("KAFKA_DB_RETRY_ATTEMPTS", "3"))
DB_RETRY_DELAY_SECONDS = float(
    os.getenv("KAFKA_DB_RETRY_DELAY_SECONDS", "1")
)

# Simulated event stream settings
DAILY_RECORD_TARGET = int(os.getenv("DAILY_RECORD_TARGET", "500"))
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "5"))
DAILY_TIMEZONE = os.getenv("DAILY_TIMEZONE", "Asia/Kolkata")
DAILY_STATE_FILE = os.getenv(
    "DAILY_STATE_FILE",
    str(DATA_DIR / "simulated_generation_state.json"),
)
SIMULATED_INVALID_PERCENTAGE = float(
    os.getenv("SIMULATED_INVALID_PERCENTAGE", "0")
)
SIMULATED_PUBLISH_RETRY_ATTEMPTS = int(
    os.getenv("SIMULATED_PUBLISH_RETRY_ATTEMPTS", "3")
)
SIMULATED_PUBLISH_RETRY_DELAY_SECONDS = float(
    os.getenv("SIMULATED_PUBLISH_RETRY_DELAY_SECONDS", "1")
)

if DAILY_RECORD_TARGET <= 0:
    raise ValueError("DAILY_RECORD_TARGET must be positive")
if BATCH_SIZE <= 0:
    raise ValueError("BATCH_SIZE must be positive")
if (
    not math.isfinite(SIMULATED_INVALID_PERCENTAGE)
    or not 0 <= SIMULATED_INVALID_PERCENTAGE <= 100
):
    raise ValueError("SIMULATED_INVALID_PERCENTAGE must be between 0 and 100")
if SIMULATED_PUBLISH_RETRY_ATTEMPTS <= 0:
    raise ValueError("SIMULATED_PUBLISH_RETRY_ATTEMPTS must be positive")
if (
    not math.isfinite(SIMULATED_PUBLISH_RETRY_DELAY_SECONDS)
    or SIMULATED_PUBLISH_RETRY_DELAY_SECONDS < 0
):
    raise ValueError("SIMULATED_PUBLISH_RETRY_DELAY_SECONDS cannot be negative")

# Monitoring settings
KAFKA_REQUEST_TIMEOUT_MS = int(
    os.getenv("KAFKA_REQUEST_TIMEOUT_MS", "5000")
)
KAFKA_ERROR_LIMIT = int(os.getenv("KAFKA_ERROR_LIMIT", "50"))
