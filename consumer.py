import os
import json
from confluent_kafka import Consumer
from dotenv import load_dotenv

env_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".env"))
load_dotenv(env_path)

conf = {
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP"),
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": os.getenv("KAFKA_API_KEY"),
    "sasl.password": os.getenv("KAFKA_API_SECRET"),
    "group.id": "flight_claim_checker",
    "auto.offset.reset": "earliest"
}

TOPIC = os.getenv("KAFKA_TOPIC")

consumer = Consumer(conf)
consumer.subscribe([TOPIC])

print(f"\n🔍 Listening to Kafka topic: {TOPIC}\n")

while True:
    msg = consumer.poll(1.0)
    if msg is None: 
        continue
    if msg.error():
        print("❌ ERROR:", msg.error())
        continue

    data = json.loads(msg.value().decode())
    print(f"📩 Received message -> {data}")
