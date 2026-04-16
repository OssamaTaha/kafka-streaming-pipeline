"""
IoT Simulator Producer
Generates random but realistic IoT sensor telemetry at high frequency.
Produces to the 'iot-telemetry' topic.
"""
import logging
import os
import random
import time
from datetime import datetime

from producers.base_producer import BaseProducer
from producers.schemas import IoTTelemetryEvent

logger = logging.getLogger(__name__)

# Simulated IoT devices
DEVICES = [
    "sensor-warehouse-01",
    "sensor-warehouse-02",
    "sensor-cold-storage-01",
    "sensor-outdoor-01",
    "sensor-server-room-01",
    "sensor-production-01",
    "sensor-production-02",
    "sensor-shipping-01",
]


class IoTSimulatorProducer(BaseProducer):
    """Produces simulated IoT sensor readings at high frequency."""

    def __init__(self, bootstrap_servers: str = None, interval: float = 1.0):
        bootstrap_servers = bootstrap_servers or os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        )
        super().__init__(
            bootstrap_servers=bootstrap_servers,
            topic="iot-telemetry",
        )
        self.interval = interval
        # Initialize device states
        self.device_states = {
            d: {
                "temp": random.uniform(18, 30),
                "humidity": random.uniform(40, 70),
                "pressure": random.uniform(1000, 1025),
                "battery": random.uniform(50, 100),
            }
            for d in DEVICES
        }

    def _generate_reading(self, device_id: str) -> IoTTelemetryEvent:
        """Generate a realistic IoT reading with gradual drift."""
        state = self.device_states[device_id]

        # Small random walk for each metric
        state["temp"] += random.gauss(0, 0.3)
        state["temp"] = max(10, min(60, state["temp"]))

        state["humidity"] += random.gauss(0, 1.0)
        state["humidity"] = max(10, min(100, state["humidity"]))

        state["pressure"] += random.gauss(0, 0.5)
        state["pressure"] = max(980, min(1040, state["pressure"]))

        state["battery"] -= random.uniform(0, 0.05)  # slow drain
        state["battery"] = max(0, state["battery"])

        return IoTTelemetryEvent(
            device_id=device_id,
            temperature=round(state["temp"], 2),
            humidity=round(state["humidity"], 2),
            pressure=round(state["pressure"], 2),
            battery=round(state["battery"], 2),
            timestamp=datetime.utcnow(),
        )

    def run(self):
        """Continuously produce IoT telemetry events."""
        logger.info(f"IoT producer started — {len(DEVICES)} devices, {self.interval}s interval")
        msg_count = 0
        start_time = time.time()
        try:
            while True:
                for device_id in DEVICES:
                    event = self._generate_reading(device_id)
                    self.produce(key=device_id, value=event.model_dump(mode="json"))
                    msg_count += 1

                self.flush()

                # Log throughput every 10 seconds
                if msg_count % (len(DEVICES) * 10) == 0:
                    elapsed = time.time() - start_time
                    rate = msg_count / elapsed if elapsed > 0 else 0
                    logger.info(f"Throughput: {rate:.1f} msgs/sec ({msg_count} total)")

                time.sleep(self.interval)
        except KeyboardInterrupt:
            logger.info("IoT producer stopped")
        finally:
            self.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    producer = IoTSimulatorProducer()
    producer.run()
