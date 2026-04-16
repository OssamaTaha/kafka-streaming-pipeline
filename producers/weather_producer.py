"""
Weather Producer
Polls Open-Meteo API (free, no key) for weather data and produces to 'weather-data' topic.
"""
import logging
import os
import time
from datetime import datetime

import requests

from producers.base_producer import BaseProducer
from producers.schemas import WeatherEvent

logger = logging.getLogger(__name__)

# Cities to monitor (with coordinates for Open-Meteo)
CITIES = {
    "Cairo": (30.0444, 31.2357),
    "Dubai": (25.2048, 55.2708),
    "Riyadh": (24.7136, 46.6753),
    "Amman": (31.9454, 35.9284),
    "London": (51.5074, -0.1278),
}

# Open-Meteo condition codes
WEATHER_CODES = {
    0: "Clear", 1: "Mainly Clear", 2: "Partly Cloudy", 3: "Overcast",
    45: "Fog", 48: "Rime Fog", 51: "Light Drizzle", 53: "Drizzle",
    55: "Dense Drizzle", 61: "Light Rain", 63: "Rain", 65: "Heavy Rain",
    71: "Light Snow", 73: "Snow", 75: "Heavy Snow", 80: "Rain Showers",
    81: "Moderate Showers", 82: "Violent Showers", 95: "Thunderstorm",
    96: "Thunderstorm w/ Hail", 99: "Severe Thunderstorm",
}


class WeatherProducer(BaseProducer):
    """Produces weather observations from Open-Meteo API."""

    def __init__(self, bootstrap_servers: str = None, interval: float = 300.0):
        bootstrap_servers = bootstrap_servers or os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        )
        super().__init__(
            bootstrap_servers=bootstrap_servers,
            topic="weather-data",
        )
        self.interval = interval

    def _fetch_weather(self, city: str, lat: float, lon: float) -> WeatherEvent:
        """Fetch current weather from Open-Meteo."""
        url = (
            f"https://api.open-meteo.com/v1/forecast?"
            f"latitude={lat}&longitude={lon}"
            f"&current=temperature_2m,relative_humidity_2m,wind_speed_10m,weather_code"
            f"&timezone=auto"
        )
        try:
            response = requests.get(url, timeout=15)
            response.raise_for_status()
            data = response.json()
            current = data.get("current", {})

            weather_code = current.get("weather_code", 0)
            condition = WEATHER_CODES.get(weather_code, "Unknown")

            return WeatherEvent(
                city=city,
                temperature=current.get("temperature_2m", 0),
                humidity=current.get("relative_humidity_2m", 0),
                wind_speed=current.get("wind_speed_10m", 0),
                condition=condition,
                timestamp=datetime.utcnow(),
            )
        except Exception as e:
            logger.error(f"Failed to fetch weather for {city}: {e}")
            raise

    def run(self):
        """Continuously produce weather events."""
        logger.info(f"Weather producer started — {len(CITIES)} cities, {self.interval}s interval")
        try:
            while True:
                for city, (lat, lon) in CITIES.items():
                    try:
                        event = self._fetch_weather(city, lat, lon)
                        self.produce(key=city, value=event.model_dump(mode="json"))
                        logger.info(f"Produced: {city} — {event.temperature}°C, {event.condition}")
                    except Exception as e:
                        logger.error(f"Error for {city}: {e}")

                self.flush()
                time.sleep(self.interval)
        except KeyboardInterrupt:
            logger.info("Weather producer stopped")
        finally:
            self.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    producer = WeatherProducer()
    producer.run()
