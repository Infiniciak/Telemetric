import json
import sys
import time
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from config import DB_DSN, KAFKA_BOOTSTRAP_SERVERS, KAFKA_GROUP_ID, KAFKA_TOPIC
from database import get_connection, init_schema, insert_telemetry_data

REQUIRED_FIELDS = ("sensor_id", "usage_percentage", "anomaly_type")

KAFKA_CONFIG = {
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "group.id": KAFKA_GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
}


def validate_telemetry_payload(data: Any) -> dict[str, Any]:
    if not isinstance(data, dict):
        raise ValueError("Ładunek JSON musi być obiektem.")

    missing = [field for field in REQUIRED_FIELDS if field not in data or data[field] is None]
    if missing:
        raise ValueError(f"Brak wymaganych pól w komunikacie: {', '.join(missing)}")

    if not isinstance(data["usage_percentage"], (int, float)) or isinstance(data["usage_percentage"], bool):
        raise ValueError("Pole 'usage_percentage' musi być liczbą.")

    return data


def connect_db_with_schema():
    conn = get_connection(DB_DSN)
    init_schema(conn)
    return conn


def main() -> None:
    conn = connect_db_with_schema()
    consumer = Consumer(KAFKA_CONFIG)
    consumer.subscribe([KAFKA_TOPIC])

    print(f"Czytam z '{KAFKA_TOPIC}' i zapisuję do TimescaleDB... (Ctrl+C żeby wyjść)")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"[BŁĄD KAFKI] {msg.error()}")
                continue

            raw_value = msg.value()
            if raw_value is None:
                continue

            try:
                raw_data = json.loads(raw_value.decode("utf-8"))
                data = validate_telemetry_payload(raw_data)

                insert_telemetry_data(conn, data)
                consumer.commit(message=msg, asynchronous=False)

                is_anomaly = bool(data.get("anomaly_indication", data["anomaly_type"] != "NORMAL"))
                status = data["anomaly_type"] if is_anomaly else "OK"
                print(
                    f"[ZAPISANO] {data['sensor_id']:<6} | p:{msg.partition()} | "
                    f"off:{msg.offset():<4} | zużycie:{data['usage_percentage']:>5}% | {status}"
                )
            except Exception as e:
                print(f"[BŁĄD PRZETWARZANIA] off:{msg.offset()} -> {e}")
                try:
                    conn.rollback()
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass
                    time.sleep(2.0)
                    conn = connect_db_with_schema()
                continue

    except KeyboardInterrupt:
        print("Zatrzymywanie konsumenta...")
    except KafkaException as e:
        print(f"[WYJĄTEK KAFKI] {e}")
    finally:
        consumer.close()
        try:
            conn.close()
        except Exception:
            pass
        print("Połączenia zamknięte.")


if __name__ == "__main__":
    main()