import json
import psycopg2
import logging
import time
from kafka import KafkaConsumer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("AllTxSink")

db_params = {
    "host": "127.0.0.1",
    "database": "fraud_db",
    "user": "user",
    "password": "password",
    "port": "5433"
}

def main():
    # 1. Critical Fix: We use '127.0.0.1' and a fixed API version to prevent background crashes
    consumer = KafkaConsumer(
        'transactions',
        bootstrap_servers=['127.0.0.1:9092'],
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        auto_offset_reset='earliest',
        group_id='all-tx-storage-group',
        api_version=(2, 6, 0),
        # Disabling background threads that crash on Windows
        heartbeat_interval_ms=0 
    )

    conn = None
    try:
        conn = psycopg2.connect(**db_params)
        cur = conn.cursor()
        logger.info("📊 All-Transactions Sink is live (Stable Mode)...")

        while True:
            # 2. Use a simple iterator instead of .poll() for better Windows stability
            message_batch = consumer.poll(timeout_ms=1000)
            
            if not message_batch:
                continue

            for tp, messages in message_batch.items():
                for message in messages:
                    tx = message.value
                    insert_query = """
                    INSERT INTO all_transactions (transaction_id, user_id, amount, merchant, city, card_type)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """
                    cur.execute(insert_query, (
                        tx['transaction_id'], tx['user_id'], tx['amount'], 
                        tx['merchant'], tx['city'], tx['card_type']
                    ))
                
                # Commit once per batch for better performance
                conn.commit()
                logger.info(f"💾 Batched {len(messages)} transactions to DB.")

    except Exception as e:
        logger.error(f"❌ Error: {e}")
    finally:
        if conn:
            conn.close()
        consumer.close()
        logger.info("Resources closed.")

if __name__ == "__main__":
    main()