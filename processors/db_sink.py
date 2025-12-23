import json
import psycopg2
import logging
import time
from kafka import KafkaConsumer

# 1. Setup Logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("DBSink")

db_params = {
    "host": "127.0.0.1",
    "database": "fraud_db",
    "user": "user",
    "password": "password",
    "port": "5433"
}

def main():
    # 2. Force 127.0.0.1 to avoid the IPv6 ::1 issues seen in your logs
    consumer = KafkaConsumer(
        'fraud_alerts',
        bootstrap_servers=['127.0.0.1:9092'],
        value_deserializer=lambda v: json.loads(v.decode('utf-8')),
        auto_offset_reset='earliest',
        group_id='db-sink-group',
        # Added these for stability
        heartbeat_interval_ms=3000,
        session_timeout_ms=30000
    )

    try:
        conn = psycopg2.connect(**db_params)
        cur = conn.cursor()
        logger.info("📡 DB Sink is connected. Waiting for alerts...")

        # 3. Using a more robust polling loop
        while True:
            # Poll for messages
            msg_pack = consumer.poll(timeout_ms=1000)
            
            for tp, messages in msg_pack.items():
                for message in messages:
                    alert = message.value
                    
                    insert_query = """
                    INSERT INTO fraud_alerts (transaction_id, user_id, amount, merchant, alert_type)
                    VALUES (%s, %s, %s, %s, %s)
                    """
                    cur.execute(insert_query, (
                        alert['transaction_id'],
                        alert['user_id'],
                        alert['amount'],
                        alert['merchant'],
                        alert['alert_type']
                    ))
                    conn.commit()
                    logger.info(f"💾 Saved Alert: {alert['user_id']} | ${alert['amount']}")
            
            # Tiny sleep to prevent CPU spike
            time.sleep(0.1)

    except Exception as e:
        logger.error(f"❌ Error in DB Sink: {e}")
    finally:
        if 'conn' in locals():
            cur.close()
            conn.close()
        consumer.close()
        logger.info("Resources closed.")

if __name__ == "__main__":
    main()