import os
from pathlib import Path
from dotenv import load_dotenv
import sys

ROOT_DIR = Path(__file__).resolve().parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=True)

KAFKA_BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC: str = os.getenv("KAFKA_TOPIC", "telemetry-components")
KAFKA_GROUP_ID: str = os.getenv("KAFKA_GROUP_ID", "telemetry-consumer-group")
DB_DSN: str = os.getenv("DB_DSN", "postgresql://admin:123@localhost:5433/telemetry")