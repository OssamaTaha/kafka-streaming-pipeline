"""
Alert Consumer
Monitors streams for threshold breaches and produces alerts to the 'alerts' topic.
"""
import logging
import os
import yaml
from datetime import datetime

from consumers.base_consumer import BaseConsumer
from producers.schemas import AlertEvent

logger = logging.getLogger(__name__)

THRESHOLDS_PATH = os.environ.get(
    "THRESHOLDS_PATH", os.path.join(os.path.dirname(__file__), "..", "config", "thresholds.yaml")
)


class AlertConsumer(BaseConsumer):
    """Monitors events and produces alerts on threshold breaches."""

    def __init__(self, bootstrap_servers: str = None):
        bootstrap_servers = bootstrap_servers or os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        )
        super().__init__(
            bootstrap_servers=bootstrap_servers,
            topics=["stock-prices", "weather-data", "iot-telemetry"],
            group_id="alert-consumer-group",
        )
        self.thresholds = self._load_thresholds()
        self.alert_count = 0

        # Import producer for sending alerts
        from kafka import KafkaProducer
        import json
        self.alert_producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        )

    def _load_thresholds(self) -> dict:
        """Load alert thresholds from YAML config."""
        try:
            with open(THRESHOLDS_PATH) as f:
                return yaml.safe_load(f)["alerts"]
        except Exception as e:
            logger.warning(f"Could not load thresholds: {e}, using defaults")
            return {
                "stock": {"price_change_percent": 5.0},
                "weather": {"temperature_high": 40.0, "wind_speed_high": 80.0},
                "iot": {"temperature_high": 50.0, "battery_low": 15.0},
            }

    def _send_alert(self, alert: AlertEvent):
        """Send alert to the alerts topic and log it."""
        self.alert_producer.send("alerts", value=alert.model_dump(mode="json"))
        self.alert_producer.flush()
        self.alert_count += 1
        logger.warning(f"ALERT [{alert.severity}]: {alert.message}")

    def process_message(self, message):
        """Check message against thresholds."""
        topic = message.topic
        value = message.value

        if topic == "stock-prices":
            self._check_stock(value)
        elif topic == "weather-data":
            self._check_weather(value)
        elif topic == "iot-telemetry":
            self._check_iot(value)

    def _check_stock(self, value: dict):
        """Check stock price change threshold."""
        threshold = self.thresholds.get("stock", {}).get("price_change_percent", 5.0)
        change = abs(value.get("change_percent", 0))

        if change >= threshold:
            alert = AlertEvent(
                alert_type="stock_price_spike",
                source="stock",
                entity_id=value["symbol"],
                message=f"Stock {value['symbol']} moved {change:.2f}% (threshold: {threshold}%)",
                severity="WARNING" if change < threshold * 2 else "CRITICAL",
                value=change,
                threshold=threshold,
                timestamp=datetime.utcnow(),
            )
            self._send_alert(alert)

    def _check_weather(self, value: dict):
        """Check weather thresholds."""
        thresholds = self.thresholds.get("weather", {})

        temp = value.get("temperature", 0)
        if temp >= thresholds.get("temperature_high", 40.0):
            alert = AlertEvent(
                alert_type="extreme_temperature",
                source="weather",
                entity_id=value["city"],
                message=f"High temperature in {value['city']}: {temp}°C",
                severity="CRITICAL",
                value=temp,
                threshold=thresholds["temperature_high"],
                timestamp=datetime.utcnow(),
            )
            self._send_alert(alert)

        wind = value.get("wind_speed", 0)
        if wind >= thresholds.get("wind_speed_high", 80.0):
            alert = AlertEvent(
                alert_type="high_wind",
                source="weather",
                entity_id=value["city"],
                message=f"High wind speed in {value['city']}: {wind} km/h",
                severity="WARNING",
                value=wind,
                threshold=thresholds["wind_speed_high"],
                timestamp=datetime.utcnow(),
            )
            self._send_alert(alert)

    def _check_iot(self, value: dict):
        """Check IoT sensor thresholds."""
        thresholds = self.thresholds.get("iot", {})

        temp = value.get("temperature", 0)
        if temp >= thresholds.get("temperature_high", 50.0):
            alert = AlertEvent(
                alert_type="iot_high_temperature",
                source="iot",
                entity_id=value["device_id"],
                message=f"Device {value['device_id']} temp: {temp}°C",
                severity="CRITICAL",
                value=temp,
                threshold=thresholds["temperature_high"],
                timestamp=datetime.utcnow(),
            )
            self._send_alert(alert)

        battery = value.get("battery", 100)
        if battery <= thresholds.get("battery_low", 15.0):
            alert = AlertEvent(
                alert_type="low_battery",
                source="iot",
                entity_id=value["device_id"],
                message=f"Device {value['device_id']} battery: {battery:.1f}%",
                severity="WARNING",
                value=battery,
                threshold=thresholds["battery_low"],
                timestamp=datetime.utcnow(),
            )
            self._send_alert(alert)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    consumer = AlertConsumer()
    consumer.run()
