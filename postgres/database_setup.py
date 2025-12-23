import psycopg2
import logging

# 1. Setup Logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("DB_Setup")

def setup_database():
    try:
        # 2. Connection Settings (Using the verified Port 5433)
        conn = psycopg2.connect(
            host="127.0.0.1",
            database="fraud_db",
            user="user",
            password="password",
            port="5433",
            connect_timeout=5
        )
        cur = conn.cursor()

        # 3. CLEAR OLD DATA (Fresh Start)
        # Dropping tables deletes all old rows and the structure so we start at zero.
        logger.info("🧹 Dropping old tables to clear previous data...")
        cur.execute("DROP TABLE IF EXISTS fraud_alerts;")
        cur.execute("DROP TABLE IF EXISTS all_transactions;")

        # 4. SCHEMA DEFINITION: Table 1 - Fraud Alerts
        # This stores only the filtered "High Value" alerts.
        logger.info("🔨 Creating table: fraud_alerts...")
        create_alerts_query = """
        CREATE TABLE fraud_alerts (
            id SERIAL PRIMARY KEY,
            transaction_id VARCHAR(100),
            user_id VARCHAR(50),
            amount DECIMAL(10, 2),
            merchant VARCHAR(255),
            alert_type VARCHAR(50),
            detected_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
        
        # 5. SCHEMA DEFINITION: Table 2 - All Transactions
        # This stores the full stream of raw data for auditing.
        logger.info("🔨 Creating table: all_transactions...")
        create_all_tx_query = """
        CREATE TABLE all_transactions (
            id SERIAL PRIMARY KEY,
            transaction_id VARCHAR(100),
            user_id VARCHAR(50),
            amount DECIMAL(10, 2),
            merchant VARCHAR(255),
            city VARCHAR(100),
            card_type VARCHAR(50),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """

        # Execute and Commit
        cur.execute(create_alerts_query)
        cur.execute(create_all_tx_query)
        
        conn.commit()
        logger.info("✨ SUCCESS: Database refreshed! Both tables are ready for live data.")

        # Close connection
        cur.close()
        conn.close()

    except Exception as e:
        logger.error(f"❌ Failed to setup database: {e}")

if __name__ == "__main__":
    setup_database()