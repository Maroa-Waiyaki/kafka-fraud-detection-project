import json
import time
import random
import logging
from kafka import KafkaProducer
from faker import Faker

# 1. Setup Logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("TransactionProducer")

fake = Faker()

# 2. Configuration
# Using 127.0.0.1 instead of 'localhost' forces IPv4, which is more stable with Docker on Windows
KAFKA_SERVER = '127.0.0.1:9092'
TOPIC_NAME = 'transactions'

def create_producer():
    """Attempt to connect to Kafka with retries."""
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_SERVER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',
            retries=5,
            # This helps the producer reconnect if the connection drops
            reconnect_backoff_ms=500
        )
        return producer
    except Exception as e:
        logger.error(f"Could not connect to Kafka: {e}")
        return None

def get_transaction():
    """Create a realistic transaction payload."""
    return {
        'transaction_id': fake.uuid4(),
        'user_id': f"user_{random.randint(100, 500)}",
        'amount': round(random.uniform(10.0, 5000.0), 2),
        'currency': 'USD',
        'timestamp': time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime()),
        'merchant': fake.company(),
        'city': fake.city(),
        # Fixed: credit_card_provider is the correct method in modern Faker
        'card_type': fake.credit_card_provider()
    }

def on_send_success(record_metadata):
    """Callback for successful delivery."""
    logger.info(f"✅ Message delivered to {record_metadata.topic} [Partition: {record_metadata.partition}]")

def on_send_error(excp):
    """Callback for failed delivery."""
    logger.error(f"❌ Delivery failed: {excp}")

def main():
    producer = create_producer()
    if not producer:
        logger.error("Failed to initialize Producer. Exiting.")
        return

    logger.info(f"🚀 Starting stream to {TOPIC_NAME}...")

    try:
        while True:
            try:
                tx = get_transaction()
                
                # Asynchronous send
                producer.send(TOPIC_NAME, value=tx).add_callback(on_send_success).add_errback(on_send_error)

                # Send 1 transaction per second
                time.sleep(1)
            except Exception as inner_e:
                logger.error(f"Error generating or sending transaction: {inner_e}")
                continue
                
    except KeyboardInterrupt:
        logger.info("Stopping producer...")
    finally:
        producer.flush()
        producer.close()

if __name__ == "__main__":
    main()