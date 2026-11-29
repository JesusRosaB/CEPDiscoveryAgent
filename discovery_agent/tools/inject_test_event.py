"""
Herramienta de verificación manual: publica un único evento con un valor claramente atípico
directamente en 'sensor-data', para poder comprobar el pipeline completo del Discovery Agent
sin depender de que datagen (distribución uniforme) produzca un Z-score > 3 por azar.

Uso (dentro del contenedor discovery-agent, o con KAFKA_BROKER=localhost:9092 en el host):
    python tools/inject_test_event.py --sensor sensor_A --field temperature --value 500
"""

import argparse
import json
import time

from kafka import KafkaProducer

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import KAFKA_BROKER  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sensor", default="sensor_A")
    parser.add_argument("--field", default="temperature")
    parser.add_argument("--value", type=float, default=500.0)
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    event = {
        "sensor_id": args.sensor,
        args.field: args.value,
        "timestamp": time.time(),
        "type": "iot_metric",
    }
    producer.send("sensor-data", event)
    producer.flush()
    print(f"✅ Evento de prueba publicado en 'sensor-data': {event}")


if __name__ == "__main__":
    main()
