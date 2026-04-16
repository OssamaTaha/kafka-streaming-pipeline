"""
Base consumer with error handling, offset management, and dead letter queue.
All consumers extend this class.
"""
import json
import logging
import os
import time
from abc import ABC, abstractmethod
from typing import Dict, Any

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable, KafkaError

logger = logging.getLogger(__name__)


class BaseConsumer(ABC):
    """Abstract base consumer with manual offset commit and DLQ support."""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        topics: list = None,
        group_id: str = "default-group",
        dlq_topic: str = "dlq",
    ):
        self.bootstrap_servers = bootstrap_servers
        self.topics = topics or []
        self.group_id = group_id
        self.dlq_topic = dlq_topic
        self.dlq_producer = None
        self.consumer = self._create_consumer()

    def _create_consumer(self) -> KafkaConsumer:
        """Create Kafka consumer with manual offset commit."""
        for attempt in range(10):
            try:
                consumer = KafkaConsumer(
                    *self.topics,
                    bootstrap_servers=self.bootstrap_servers,
                    group_id=self.group_id,
                    enable_auto_commit=False,
                    auto_offset_reset="earliest",
                    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                    key_deserializer=lambda k: k.decode("utf-8") if k else None,
                    max_poll_records=100,
                    session_timeout_ms=30000,
                    heartbeat_interval_ms=10000,
                )
                logger.info(f"Consumer '{self.group_id}' connected, subscribed to {self.topics}")
                return consumer
            except NoBrokersAvailable:
                logger.warning(f"Attempt {attempt+1}/10: Kafka not available, retrying in 5s...")
                time.sleep(5)

        raise ConnectionError(f"Could not connect to Kafka after 10 attempts")

    def _get_dlq_producer(self):
        """Lazy-init DLQ producer."""
        if self.dlq_producer is None:
            from kafka import KafkaProducer
            self.dlq_producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
            )
        return self.dlq_producer

    def send_to_dlq(self, message, error: str):
        """Send a failed message to the dead letter queue."""
        try:
            dlq_payload = {
                "original_topic": message.topic,
                "original_partition": message.partition,
                "original_offset": message.offset,
                "original_key": message.key,
                "original_value": message.value,
                "error": error,
                "failed_at": time.time(),
            }
            producer = self._get_dlq_producer()
            producer.send(self.dlq_topic, value=dlq_payload)
            producer.flush()
            logger.warning(f"Sent message to DLQ: topic={message.topic}, offset={message.offset}, error={error}")
        except Exception as e:
            logger.error(f"Failed to send to DLQ: {e}")

    def run(self):
        """Main consumer loop with manual offset management."""
        logger.info(f"Consumer '{self.group_id}' starting...")
        try:
            for message in self.consumer:
                try:
                    self.process_message(message)
                    # Commit offset after successful processing
                    self.consumer.commit()
                except Exception as e:
                    logger.error(f"Error processing message: {e}")
                    self.send_to_dlq(message, str(e))
                    # Still commit so we don't retry forever
                    self.consumer.commit()
        except KeyboardInterrupt:
            logger.info("Consumer stopped by user")
        finally:
            self.consumer.close()
            if self.dlq_producer:
                self.dlq_producer.close()
            logger.info("Consumer closed")

    @abstractmethod
    def process_message(self, message):
        """Process a single message. Must be implemented by subclasses."""
        pass
