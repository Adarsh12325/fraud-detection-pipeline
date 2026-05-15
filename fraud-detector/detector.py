import os
import json
import logging
import threading
import time
from datetime import datetime, timezone
from collections import defaultdict

from fastapi import FastAPI, HTTPException
import uvicorn
from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

KAFKA_BROKERS = os.environ.get('KAFKA_BROKERS', 'localhost:9092')
SCHEMA_REGISTRY_URL = os.environ.get('SCHEMA_REGISTRY_URL', 'http://localhost:8081')
RAW_TRANSACTIONS_TOPIC = os.environ.get('RAW_TRANSACTIONS_TOPIC', 'raw-transactions')
KNOWN_FRAUDSTERS_TOPIC = os.environ.get('KNOWN_FRAUDSTERS_TOPIC', 'known-fraudsters')
FRAUD_ALERTS_TOPIC = os.environ.get('FRAUD_ALERTS_TOPIC', 'fraud-alerts')
API_PORT = int(os.environ.get('FRAUD_DETECTOR_API_PORT', 8000))
WINDOW_SIZE_MS = int(os.environ.get('WINDOW_SIZE_MINUTES', 10)) * 60 * 1000
GRACE_PERIOD_MS = int(os.environ.get('GRACE_PERIOD_MINUTES', 2)) * 60 * 1000

SCHEMA_PATH = "schemas/transaction_event.avsc"

app = FastAPI()

known_fraudsters = {}

state_store = defaultdict(lambda: defaultdict(lambda: {"transaction_count": 0, "merchants": set(), "alerted": False}))

producer = None

def get_window_start(timestamp_ms):
    return timestamp_ms - (timestamp_ms % WINDOW_SIZE_MS)

@app.get("/card-state/{card_id}")
def get_card_state(card_id: str):
    if card_id not in state_store or not state_store[card_id]:
        raise HTTPException(status_code=404, detail="Card state not found")
    
    latest_window_start = max(state_store[card_id].keys())
    window_data = state_store[card_id][latest_window_start]
    
    window_start_dt = datetime.fromtimestamp(latest_window_start / 1000, tz=timezone.utc).isoformat()
    window_end_dt = datetime.fromtimestamp((latest_window_start + WINDOW_SIZE_MS) / 1000, tz=timezone.utc).isoformat()
    
    return {
        "card_id": card_id,
        "active_window_start": window_start_dt,
        "active_window_end": window_end_dt,
        "transaction_count": window_data["transaction_count"],
        "distinct_merchants": list(window_data["merchants"])
    }

def produce_alert(alert_payload):
    global producer
    if producer is None:
        producer = Producer({
            'bootstrap.servers': KAFKA_BROKERS,
            'client.id': 'fraud-detector-producer',
            'enable.idempotence': True,
            'acks': 'all'
        })
    
    producer.produce(
        topic=FRAUD_ALERTS_TOPIC,
        key=alert_payload["card_id"].encode('utf-8'),
        value=json.dumps(alert_payload).encode('utf-8')
    )
    producer.poll(0)

# Track the maximum observed event time to manage watermarks
max_observed_timestamp = 0

def process_transaction(tx):
    global max_observed_timestamp
    card_id = tx["card_id"]
    timestamp = tx["timestamp"]
    merchant_id = tx["merchant_id"]

    max_observed_timestamp = max(max_observed_timestamp, timestamp)

    # 1. Known Fraudster Check
    if card_id in known_fraudsters:
        alert = {
            "card_id": card_id,
            "alert_type": "known_fraudster",
            "reason": known_fraudsters[card_id].get("reason", "unknown"),
            "transaction_details": tx
        }
        logger.info(f"Generated known fraudster alert for card {card_id}")
        produce_alert(alert)
        return

    # 2. Windowed Fraud Check
    window_start = get_window_start(timestamp)
    window_end = window_start + WINDOW_SIZE_MS

    # Late Event Handling (Grace Period)
    if max_observed_timestamp > window_end + GRACE_PERIOD_MS:
        logger.warning(f"Dropping late event for card {card_id} at {timestamp} (window ended {window_end})")
        return

    window_state = state_store[card_id][window_start]
    
    window_state["transaction_count"] += 1
    window_state["merchants"].add(merchant_id)

    if window_state["transaction_count"] >= 5 and len(window_state["merchants"]) >= 3:
        if not window_state["alerted"]:
            alert = {
                "card_id": card_id,
                "alert_type": "windowed_fraud",
                "window_start": datetime.fromtimestamp(window_start / 1000, tz=timezone.utc).isoformat(),
                "window_end": datetime.fromtimestamp(window_end / 1000, tz=timezone.utc).isoformat(),
                "transaction_count": window_state["transaction_count"],
                "distinct_merchant_count": len(window_state["merchants"])
            }
            logger.info(f"Generated windowed fraud alert for card {card_id}")
            produce_alert(alert)
            window_state["alerted"] = True

def kafka_consumer_loop():
    time.sleep(20) # Give Kafka topics time to be created
    
    schema_registry_conf = {'url': SCHEMA_REGISTRY_URL}
    schema_registry_client = SchemaRegistryClient(schema_registry_conf)

    with open(SCHEMA_PATH, "r") as f:
        schema_str = f.read()

    avro_deserializer = AvroDeserializer(schema_registry_client, schema_str)

    consumer_conf = {
        'bootstrap.servers': KAFKA_BROKERS,
        'group.id': 'fraud-detector-group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False
    }

    consumer = Consumer(consumer_conf)
    consumer.subscribe([KNOWN_FRAUDSTERS_TOPIC, RAW_TRANSACTIONS_TOPIC])

    logger.info("Started Kafka consumer loop...")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error(f"Consumer error: {msg.error()}")
                continue
            
            topic = msg.topic()
            
            if topic == KNOWN_FRAUDSTERS_TOPIC:
                key = msg.key().decode('utf-8') if msg.key() else None
                value = msg.value().decode('utf-8') if msg.value() else None
                if key and value:
                    known_fraudsters[key] = json.loads(value)
                    logger.info(f"Updated known fraudsters: {key}")
            
            elif topic == RAW_TRANSACTIONS_TOPIC:
                value = avro_deserializer(msg.value(), SerializationContext(topic, MessageField.VALUE))
                process_transaction(value)

            # Manually commit offset
            consumer.commit(asynchronous=True)
            
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        if producer is not None:
            producer.flush()

@app.on_event("startup")
def startup_event():
    thread = threading.Thread(target=kafka_consumer_loop, daemon=True)
    thread.start()

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=API_PORT)
