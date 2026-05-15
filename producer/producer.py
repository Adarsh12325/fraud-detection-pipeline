import os
import time
import json
import random
import logging
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

KAFKA_BROKERS = os.environ.get('KAFKA_BROKERS', 'localhost:9092')
SCHEMA_REGISTRY_URL = os.environ.get('SCHEMA_REGISTRY_URL', 'http://localhost:8081')
RAW_TRANSACTIONS_TOPIC = os.environ.get('RAW_TRANSACTIONS_TOPIC', 'raw-transactions')
KNOWN_FRAUDSTERS_TOPIC = os.environ.get('KNOWN_FRAUDSTERS_TOPIC', 'known-fraudsters')
PRODUCER_DELAY_SECONDS = float(os.environ.get('PRODUCER_DELAY_SECONDS', '0.1'))

SCHEMA_PATH = "schemas/transaction_event.avsc"

def delivery_report(err, msg):
    if err is not None:
        logger.error(f"Delivery failed for record {msg.key()}: {err}")

def seed_known_fraudsters(producer):
    logger.info("Seeding known fraudsters...")
    fraudsters = [
        {"key": "card-id-fraud-1", "value": {"reason": "stolen"}},
        {"key": "card-id-fraud-2", "value": {"reason": "previously_flagged"}}
    ]
    for f in fraudsters:
        producer.produce(
            topic=KNOWN_FRAUDSTERS_TOPIC,
            key=f["key"].encode('utf-8'),
            value=json.dumps(f["value"]).encode('utf-8'),
            on_delivery=delivery_report
        )
    producer.flush()
    logger.info("Known fraudsters seeded.")

def generate_transactions():
    """Generates an infinite stream of transactions for testing."""
    normal_cards = [f"card-normal-{i}" for i in range(10)]
    merchants = [f"merchant-{i}" for i in range(20)]
    countries = ["US", "UK", "CA", "FR", "DE"]

    window_fraud_card = "card-id-test-window"
    window_fraud_merchants = ["merchant-w1", "merchant-w2", "merchant-w3", "merchant-w4", "merchant-w5"]
    
    counter = 0
    window_fraud_counter = 0

    while True:
        counter += 1
        current_time = int(time.time() * 1000)

        # Inject known fraudster
        if counter % 100 == 0:
            yield {
                "card_id": "card-id-fraud-1",
                "merchant_id": random.choice(merchants),
                "amount": round(random.uniform(10.0, 500.0), 2),
                "timestamp": current_time,
                "country_code": random.choice(countries)
            }
        
        # Inject window fraud scenario (5 transactions, 5 merchants)
        elif counter % 150 == 0:
            window_fraud_counter = 5
        
        if window_fraud_counter > 0:
            yield {
                "card_id": window_fraud_card,
                "merchant_id": window_fraud_merchants[5 - window_fraud_counter],
                "amount": round(random.uniform(50.0, 200.0), 2),
                "timestamp": current_time,
                "country_code": "US"
            }
            window_fraud_counter -= 1
        
        else:
            yield {
                "card_id": random.choice(normal_cards),
                "merchant_id": random.choice(merchants),
                "amount": round(random.uniform(5.0, 1000.0), 2),
                "timestamp": current_time,
                "country_code": random.choice(countries)
            }

def main():
    time.sleep(10) # wait for kafka topics
    
    schema_registry_conf = {'url': SCHEMA_REGISTRY_URL}
    schema_registry_client = SchemaRegistryClient(schema_registry_conf)

    with open(SCHEMA_PATH, "r") as f:
        schema_str = f.read()

    avro_serializer = AvroSerializer(schema_registry_client, schema_str)

    producer_conf = {
        'bootstrap.servers': KAFKA_BROKERS,
        'client.id': 'transaction-producer',
        'enable.idempotence': True,
        'acks': 'all',
    }

    producer = Producer(producer_conf)

    seed_known_fraudsters(producer)

    logger.info("Starting to produce transactions...")
    for tx in generate_transactions():
        try:
            producer.produce(
                topic=RAW_TRANSACTIONS_TOPIC,
                key=tx["card_id"].encode('utf-8'),
                value=avro_serializer(tx, SerializationContext(RAW_TRANSACTIONS_TOPIC, MessageField.VALUE)),
                on_delivery=delivery_report
            )
            producer.poll(0)
            time.sleep(PRODUCER_DELAY_SECONDS)
        except Exception as e:
            logger.error(f"Error producing message: {e}")

if __name__ == '__main__':
    main()
