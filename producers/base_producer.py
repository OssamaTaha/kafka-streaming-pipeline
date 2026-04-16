"""
Base producer with retry logic, logging, and error handling.
All producers extend this class.
"""
import json
import logging
import time
from abc import ABC, abstractmethod
from typing import Any, Dict

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

logger = logging.getLogger(__name__)


class BaseProducer(ABC):
    """Abstract base producer with built-in retry and error handling."""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        topic: str = "",
        retries: int = 5,
        retry_delay: int = 5,
    ):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.retries = retries
        self.retry_delay = retry_delay
        self.producer = self._create_producer()

    def _create_producer(self) -> KafkaProducer:
        """Create Kafka producer with retry logic."""
        for attempt in range(self.retries):
            try:
                producer = KafkaProducer(
                    bootstrap_servers=self.bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                    key_serializer=lambda k: k.encode("utf-8") if k else None,
                    acks="all",
                    retries=3,
                    max_in_flight_requests_per_connection=5,
                    compression_type="snappy",
                )
                logger.info(f"Producer connected to {self.bootstrap_servers}")
                return producer
            except NoBrokersAvailable:
                logger.warning(
                    f"Attempt {attempt+1}/{self.retries}: Kafka not available, "
                    f"retrying in {self.retry_delay}s..."
                )
                time.sleep(self.retry_delay)

        raise ConnectionError(f"Could not connect to Kafka after {self.retries} attempts")

    def produce(self, key: str, value: Dict[str, Any]) -> None:
        """Send a message to the topic."""
        try:
            future = self.producer.send(self.topic, key=key, value=value)
            future.add_callback(self._on_send_success)
            future.add_errback(self._on_send_error)
        except KafkaError as e:
            logger.error(f"Failed to produce message: {e}")

    def _on_send_success(self, record_metadata):
        logger.debug(
            f"Message sent to {record_metadata.topic} "
            f"[partition={record_metadata.partition}, offset={record_metadata.offset}]"
        )

    def _on_send_error(self, exc):
        logger.error(f"Produce failed: {exc}")

    def flush(self):
        """Flush pending messages."""
        self.producer.flush()

    def close(self):
        """Close the producer."""
        self.producer.flush()
        self.producer.close()
        logger.info("Producer closed")

    @abstractmethod
    def run(self):
        """Run the producer's main loop. Must be implemented by subclasses."""
        pass
