import os
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

KAFKA_BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC: str = os.getenv("KAFKA_TOPIC", "telemetry-components")
KAFKA_GROUP_ID: str = os.getenv("KAFKA_GROUP_ID", "telemetry-consumer-group")
DB_DSN: str = os.getenv("DB_DSN", "postgresql://admin:123@127.0.0.1:5433/telemetry")