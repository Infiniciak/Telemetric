import json
import os
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from confluent_kafka import Producer
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

load_dotenv(ROOT_DIR / ".env", override=False)

from config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC

PUBLISH_INTERVAL_SEC = float(os.getenv("PRODUCER_INTERVAL_SEC", "1.0"))
ANOMALY_PROB = float(os.getenv("PRODUCER_ANOMALY_PROB", "0.05"))
TREND_PROB = float(os.getenv("PRODUCER_TREND_PROB", "0.04"))

SENSORS: list[dict[str, str]] = [
    {"sensor_id": "cpu-01", "component_type": "cpu_data", "domain": "datacenter"},
    {"sensor_id": "mem-01", "component_type": "memory_data", "domain": "datacenter"},
    {"sensor_id": "inv-01", "component_type": "inverter_data", "domain": "datacenter_res"},
    {"sensor_id": "bat-01", "component_type": "battery_data", "domain": "datacenter_res"},
]


def delivery_callback(err, msg) -> None:
    if err is not None:
        print(f"[PRODUCER-ERR] Nie udało się wysłać wiadomości: {err}")


def build_sensor_state() -> dict[str, dict[str, Any]]:
    state: dict[str, dict[str, Any]] = {}
    for s in SENSORS:
        sid = s["sensor_id"]
        is_dc = s["domain"] == "datacenter"
        state[sid] = {
            "usage": random.uniform(35.0, 55.0) if is_dc else random.uniform(45.0, 70.0),
            "trend_remaining": 0,
            "trend_step": 0.0,
        }
    return state


def generate_payload(sensor: dict[str, str], st: dict[str, Any], rng: random.Random) -> dict[str, Any]:
    sid = sensor["sensor_id"]
    domain = sensor["domain"]
    comp = sensor["component_type"]
    is_dc = domain == "datacenter"

    anomaly_type = "NORMAL"
    anomaly_indication = False

    if st["trend_remaining"] > 0:
        st["usage"] = min(99.5, st["usage"] + st["trend_step"])
        st["trend_remaining"] -= 1
        if st["usage"] >= 85.0:
            anomaly_type = "TREND_OVERLOAD"
            anomaly_indication = True
    else:
        roll = rng.random()
        if roll < TREND_PROB:
            st["trend_remaining"] = rng.randint(8, 15)
            st["trend_step"] = rng.uniform(2.2, 4.5)
            st["usage"] = min(99.5, st["usage"] + st["trend_step"])
            anomaly_type = "TREND_OVERLOAD"
            anomaly_indication = True
        elif roll < TREND_PROB + ANOMALY_PROB:
            st["usage"] = rng.uniform(88.0, 99.0)
            anomaly_type = "SPIKE"
            anomaly_indication = True
        else:
            base = rng.uniform(38.0, 58.0) if is_dc else rng.uniform(45.0, 72.0)
            st["usage"] = max(5.0, min(84.0, 0.7 * st["usage"] + 0.3 * base + rng.uniform(-3.0, 3.0)))

    usage = round(float(st["usage"]), 2)

    if is_dc:
        secondary_value = round(rng.uniform(42.0, 82.0 if not anomaly_indication else 95.0), 2)  # np. temp / I/O
        tertiary_value = round(rng.uniform(1.0, 12.0 if not anomaly_indication else 35.0), 2)    # np. load / queue
    else:
        secondary_value = round(rng.uniform(200.0, 650.0), 2)  # np. moc / napięcie
        tertiary_value = round(rng.uniform(25.0, 60.0 if not anomaly_indication else 80.0), 2)

    health_score = round(max(0.05, min(1.0, 1.0 - (usage / 120.0) - (0.25 if anomaly_indication else 0.0))), 3)

    return {
        "time": datetime.now(timezone.utc).isoformat(),
        "sensor_id": sid,
        "component_type": comp,
        "domain": domain,
        "usage_percentage": usage,
        "secondary_value": secondary_value,
        "tertiary_value": tertiary_value,
        "health_score": health_score,
        "anomaly_indication": anomaly_indication,
        "anomaly_type": anomaly_type,
    }


def main() -> None:
    rng = random.Random(42)
    producer = Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "client.id": "telemetry-producer",
            "acks": "all",
            "linger.ms": 50,
        }
    )
    state = build_sensor_state()

    print(f"Wysyłam telemetrię na topic '{KAFKA_TOPIC}' ({KAFKA_BOOTSTRAP_SERVERS})... Ctrl+C aby zatrzymać.")

    try:
        while True:
            for sensor in SENSORS:
                sid = sensor["sensor_id"]
                payload = generate_payload(sensor, state[sid], rng)
                encoded = json.dumps(payload).encode("utf-8")

                producer.produce(
                    topic=KAFKA_TOPIC,
                    key=sid.encode("utf-8"),
                    value=encoded,
                    callback=delivery_callback,
                )

            producer.poll(0)
            time.sleep(PUBLISH_INTERVAL_SEC)
    except KeyboardInterrupt:
        print("\nZatrzymywanie producenta...")
    finally:
        producer.flush(timeout=10)
        print("Bufor Kafki opróżniony.")


if __name__ == "__main__":
    main()