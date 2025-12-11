import json
import os
from confluent_kafka import Producer
from dotenv import load_dotenv

# ================= LOAD ENV =================
# Correct path loader regardless where script runs
env_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".env"))
load_dotenv(env_path)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP")
KAFKA_API_KEY = os.getenv("KAFKA_API_KEY")
KAFKA_API_SECRET = os.getenv("KAFKA_API_SECRET")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "insurance_claim")

print("\n🔎 ENV CHECK:")
print("BOOTSTRAP =>", KAFKA_BOOTSTRAP)
print("API KEY   =>", KAFKA_API_KEY[:6] + "**** (hidden)" if KAFKA_API_KEY else None)

# ========= KAFKA CONFIG =========
config = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": KAFKA_API_KEY,
    "sasl.password": KAFKA_API_SECRET
}

producer = Producer(config)

def delivery_report(err, msg):
    if err:
        print("❌ Failed:", err)
    else:
        print(f"📨 Delivered -> {msg.value()[:60]}... | offset {msg.offset()}")

# ============ LOAD JSON & SEND TO KAFKA ============
file_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "kafka_messages.json"))

with open(file_path, "r") as f:
    for line in f:
        record = json.loads(line.strip())
        producer.produce(
            KAFKA_TOPIC,
            key=str(record.get("flight_id","unknown")),
            value=json.dumps(record),
            callback=delivery_report
        )
        producer.poll(0)

producer.flush()
print("\n🔥 All records successfully pushed to Kafka!\n")
