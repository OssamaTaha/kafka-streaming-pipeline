"""
PostgreSQL Sink Consumer
Writes all raw events to PostgreSQL tables. Simulates a "sink connector" pattern.
"""
import logging
import os
from datetime import datetime

import psycopg2
from psycopg2.extras import execute_values

from consumers.base_consumer import BaseConsumer

logger = logging.getLogger(__name__)

POSTGRES_URL = os.environ.get(
    "POSTGRES_URL",
    "postgresql://kafka_user:kafka_pass@localhost:5433/kafka_streaming",
)

# Topic to table mapping
TOPIC_TABLE_MAP = {
    "stock-prices": "stock_prices",
    "weather-data": "weather_data",
    "iot-telemetry": "iot_telemetry",
    "alerts": "alerts",
}


class SinkConsumer(BaseConsumer):
    """Writes Kafka messages to PostgreSQL."""

    def __init__(self, bootstrap_servers: str = None):
        bootstrap_servers = bootstrap_servers or os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        )
        super().__init__(
            bootstrap_servers=bootstrap_servers,
            topics=["stock-prices", "weather-data", "iot-telemetry", "alerts"],
            group_id="sink-consumer-group",
        )
        self.conn = self._connect_db()
        self.msg_count = 0

    def _connect_db(self):
        """Connect to PostgreSQL with retry."""
        for attempt in range(10):
            try:
                conn = psycopg2.connect(POSTGRES_URL)
                conn.autocommit = True
                logger.info("Sink consumer connected to PostgreSQL")
                return conn
            except Exception as e:
                logger.warning(f"DB connection attempt {attempt+1}/10 failed: {e}")
                import time; time.sleep(3)
        raise ConnectionError("Could not connect to PostgreSQL")

    def process_message(self, message):
        """Route message to appropriate PostgreSQL table."""
        topic = message.topic
        value = message.value
        table = TOPIC_TABLE_MAP.get(topic)

        if not table:
            logger.warning(f"Unknown topic: {topic}")
            return

        try:
            with self.conn.cursor() as cur:
                if topic == "stock-prices":
                    cur.execute(
                        """INSERT INTO stock_prices (symbol, price, volume, event_timestamp)
                           VALUES (%s, %s, %s, %s)""",
                        (value["symbol"], value["price"],
                         value.get("volume"), value["timestamp"]),
                    )
                elif topic == "weather-data":
                    cur.execute(
                        """INSERT INTO weather_data (city, temperature, humidity, wind_speed, condition, event_timestamp)
                           VALUES (%s, %s, %s, %s, %s, %s)""",
                        (value["city"], value["temperature"], value["humidity"],
                         value["wind_speed"], value["condition"], value["timestamp"]),
                    )
                elif topic == "iot-telemetry":
                    cur.execute(
                        """INSERT INTO iot_telemetry (device_id, temperature, humidity, pressure, battery, event_timestamp)
                           VALUES (%s, %s, %s, %s, %s, %s)""",
                        (value["device_id"], value["temperature"], value["humidity"],
                         value["pressure"], value["battery"], value["timestamp"]),
                    )
                elif topic == "alerts":
                    cur.execute(
                        """INSERT INTO alerts (alert_type, source, entity_id, message, severity, value, threshold, event_timestamp)
                           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
                        (value["alert_type"], value["source"], value["entity_id"],
                         value["message"], value.get("severity", "WARNING"),
                         value.get("value"), value.get("threshold"), value["timestamp"]),
                    )

            self.msg_count += 1
            if self.msg_count % 500 == 0:
                logger.info(f"Sink: {self.msg_count} messages written to PostgreSQL")

        except Exception as e:
            logger.error(f"DB write error: {e}")
            # Reconnect on connection error
            if "connection" in str(e).lower():
                self.conn = self._connect_db()
            raise


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    consumer = SinkConsumer()
    consumer.run()
