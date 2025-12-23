import json
import logging
from kafka import KafkaConsumer, KafkaProducer

# 1. Setup Logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("FraudDetector")

# 2. Configuration
KAFKA_SERVER = '127.0.0.1:9092'
SOURCE_TOPIC = 'transactions'
ALERT_TOPIC = 'fraud_alerts'

def main():
    # Consumer: Reads from the raw transactions
    # 'group_id' is vital for interviews—it allows Kafka to track which messages this service has read
    consumer = KafkaConsumer(
        SOURCE_TOPIC,
        bootstrap_servers=[KAFKA_SERVER],
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        auto_offset_reset='latest',
        group_id='fraud-detection-group'
    )

    # Producer: Sends high-value alerts to a separate topic
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_SERVER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    logger.info(f"🕵️ Fraud Detector is live. Monitoring topic: {SOURCE_TOPIC}...")

    try:
        for message in consumer:
            tx = message.value
            amount = tx.get('amount', 0)
            user = tx.get('user_id')

            # 3. Fraud Logic: Threshold Detection
            if amount > 4000:
                alert_msg = {
                    'alert_type': 'HIGH_VALUE_TRANSACTION',
                    'user_id': user,
                    'amount': amount,
                    'transaction_id': tx.get('transaction_id'),
                    'merchant': tx.get('merchant'),
                    'timestamp': tx.get('timestamp')
                }
                
                # Send to the alerts topic
                producer.send(ALERT_TOPIC, value=alert_msg)
                logger.warning(f"🚨 ALERT: High value transaction by {user}: ${amount} at {tx.get('merchant')}")
            else:
                logger.info(f"✅ Transaction OK: {user} (${amount})")

    except KeyboardInterrupt:
        logger.info("Shutting down Fraud Detector...")
    finally:
        consumer.close()
        producer.close()

if __name__ == "__main__":
    main()