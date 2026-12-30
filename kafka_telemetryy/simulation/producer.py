from confluent_kafka import Producer
import time
import json
import random
from datetime import datetime, timezone
from config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC

configuration = {
    'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
}

producer = Producer(configuration)

components = [
    {"sensor_id": "cpu-01", "component_type": "cpu_data"},
    {"sensor_id": "gpu-01", "component_type": "gpu_data"},
    {"sensor_id": "mem-01", "component_type": "memory_data"},
]

topic = KAFKA_TOPIC

def delivery_report(error, message):
    key = message.key().decode("utf-8") if message.key() else "Brak klucza"
    if error is not None:
        print(f"[BŁĄD] {key} -> {error}")
        return
    
    data = json.loads(message.value().decode("utf-8"))
    status = data["anomaly_type"] if data["anomaly_indication"] else "OK"
    print(
        f"[POPRAWNY] {key:<6} | p:{message.partition()} | off:{message.offset():<4} | "
        f"użycie:{data['usage_percentage']:>5}% | {status}"
    )

try:
    while True:
     component = random.choice(components)
     sensor_id = component['sensor_id']
     component_type = component["component_type"]
     anomaly_list = ['NORMAL','DROP','LEVEL_SHIFT','DRIFT','SPIKE']
     anomaly_wages = (0.85,0.04,0.03,0.03,0.05)
     anomaly_type = random.choices(anomaly_list, weights=anomaly_wages, k=1)[0]
     anomaly_indication = anomaly_type != "NORMAL"
     usage_percentage = round(random.uniform(20.0,70.0),2)

     dictionary = {
            'sensor_id': sensor_id,
            'component_type': component_type,
            'timestamp':time.time(),
            'usage_percentage': usage_percentage,
            'anomaly_indication': anomaly_indication,
            'anomaly_type': anomaly_type
        }


     payload = json.dumps(dictionary).encode("utf-8")

     producer.produce(
         topic = "telemetry-components",
         key = sensor_id.encode("utf-8"),
         value = payload,
         callback=delivery_report,
     )

     producer.poll(0)
     time.sleep(1)

except KeyboardInterrupt:
    print("Przerwano działanie producenta")
finally:
    print("Czyszczenie bufora producenta.")
    producer.flush()