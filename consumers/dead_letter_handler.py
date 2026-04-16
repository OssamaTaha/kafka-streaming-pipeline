"""
Dead Letter Queue Handler
Processes messages from the DLQ topic for debugging and manual inspection.
"""
import json
import logging
import os

import psycopg2

from consumers.base_consumer import BaseConsumer

logger = logging.getLogger(__name__)

POSTGRES_URL = os.environ.get(
    "POSTGRES_URL",
    "postgresql://kafka_user:kafka_pass@localhost:5433/kafka_streaming",
)


class DeadLetterHandler(BaseConsumer):
    """Processes dead letter queue messages and stores them in PostgreSQL."""

    def __init__(self, bootstrap_servers: str = None):
        bootstrap_servers = bootstrap_servers or os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        )
        super().__init__(
            bootstrap_servers=bootstrap_servers,
            topics=["dlq"],
            group_id="dlq-handler-group",
        )
        self.conn = self._connect_db()
        self.dlq_count = 0

    def _connect_db(self):
        for attempt in range(10):
            try:
                conn = psycopg2.connect(POSTGRES_URL)
                conn.autocommit = True
                return conn
            except Exception:
                import time; time.sleep(3)
        raise ConnectionError("Could not connect to PostgreSQL")

    def process_message(self, message):
        """Store DLQ message in PostgreSQL for inspection."""
        value = message.value
        try:
            with self.conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO dead_letter_queue
                       (topic, partition_id, offset_id, key, payload, error_message)
                       VALUES (%s, %s, %s, %s, %s, %s)""",
                    (
                        value.get("original_topic"),
                        value.get("original_partition"),
                        value.get("original_offset"),
                        value.get("original_key"),
                        json.dumps(value.get("original_value")),
                        value.get("error"),
                    ),
                )
            self.dlq_count += 1
            logger.warning(
                f"DLQ message stored: topic={value.get('original_topic')}, "
                f"error={value.get('error', 'unknown')[:100]}"
            )
        except Exception as e:
            logger.error(f"Failed to store DLQ message: {e}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    consumer = DeadLetterHandler()
    consumer.run()
