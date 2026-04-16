"""
Aggregation Consumer
Performs windowed aggregation (5-min tumbling windows) on stock prices.
Calculates OHLCV and produces to 'stock-prices-agg' topic.
"""
import json
import logging
import os
from collections import defaultdict
from datetime import datetime, timedelta

from consumers.base_consumer import BaseConsumer

logger = logging.getLogger(__name__)


class AggregationConsumer(BaseConsumer):
    """Windowed aggregation consumer for stock prices (OHLCV)."""

    def __init__(self, bootstrap_servers: str = None, window_minutes: int = 5):
        bootstrap_servers = bootstrap_servers or os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        )
        super().__init__(
            bootstrap_servers=bootstrap_servers,
            topics=["stock-prices"],
            group_id="aggregation-consumer-group",
        )
        self.window_minutes = window_minutes

        # Import producer for publishing aggregations
        from kafka import KafkaProducer
        self.agg_producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
        )

        # Window buffers: symbol -> window_key -> list of events
        self.windows = defaultdict(lambda: defaultdict(list))
        self.current_window_start = self._get_window_start(datetime.utcnow())
        self.agg_count = 0

    def _get_window_start(self, ts: datetime) -> datetime:
        """Calculate the start of the tumbling window for a timestamp."""
        minute = (ts.minute // self.window_minutes) * self.window_minutes
        return ts.replace(minute=minute, second=0, microsecond=0)

    def process_message(self, message):
        """Buffer messages and emit aggregations when window closes."""
        value = message.value
        symbol = value.get("symbol", "UNKNOWN")
        ts = datetime.fromisoformat(value["timestamp"].replace("Z", "+00:00")) if isinstance(value["timestamp"], str) else value["timestamp"]
        if isinstance(ts, str):
            ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))

        window_start = self._get_window_start(ts)
        window_key = window_start.isoformat()

        # Buffer the event
        self.windows[symbol][window_key].append(value)

        # Check if we should emit completed windows
        self._emit_completed_windows(symbol, window_start)

    def _emit_completed_windows(self, symbol: str, current_window_start: datetime):
        """Emit aggregations for windows that are complete."""
        windows_to_remove = []

        for window_key, events in self.windows[symbol].items():
            window_start = datetime.fromisoformat(window_key)
            window_end = window_start + timedelta(minutes=self.window_minutes)

            # Only emit if the window is in the past
            if window_end <= current_window_start:
                if events:
                    agg = self._calculate_ohlcv(symbol, window_start, window_end, events)
                    self.agg_producer.send(
                        "stock-prices-agg",
                        key=symbol,
                        value=agg,
                    )
                    self.agg_count += 1
                    logger.info(
                        f"OHLCV {symbol} [{window_start.strftime('%H:%M')}-{window_end.strftime('%H:%M')}]: "
                        f"O={agg['open_price']:.2f} H={agg['high_price']:.2f} "
                        f"L={agg['low_price']:.2f} C={agg['close_price']:.2f} V={agg['volume']}"
                    )
                windows_to_remove.append(window_key)

        for key in windows_to_remove:
            del self.windows[symbol][key]

        self.agg_producer.flush()

    def _calculate_ohlcv(self, symbol: str, window_start, window_end, events) -> dict:
        """Calculate OHLCV from events in a window."""
        prices = [e["price"] for e in events]
        volumes = [e.get("volume", 0) for e in events if e.get("volume")]

        return {
            "symbol": symbol,
            "window_start": window_start.isoformat(),
            "window_end": window_end.isoformat(),
            "open_price": round(prices[0], 4),
            "high_price": round(max(prices), 4),
            "low_price": round(min(prices), 4),
            "close_price": round(prices[-1], 4),
            "volume": sum(volumes),
            "trade_count": len(events),
        }


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    consumer = AggregationConsumer()
    consumer.run()
