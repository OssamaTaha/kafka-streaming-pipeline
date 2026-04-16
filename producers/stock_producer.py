"""
Stock Price Producer
Polls a simulated stock price API and produces to the 'stock-prices' topic.
Uses random walk for realistic price movement (no API key needed).
"""
import json
import logging
import os
import random
import time
from datetime import datetime

from producers.base_producer import BaseProducer
from producers.schemas import StockPriceEvent

logger = logging.getLogger(__name__)

# Simulated stocks with base prices
STOCKS = {
    "AAPL": 178.50,
    "GOOGL": 141.80,
    "MSFT": 378.90,
    "AMZN": 178.25,
    "TSLA": 175.30,
    "META": 485.60,
    "NVDA": 820.40,
    "JPM": 195.70,
}

# Current prices (will drift from base)
current_prices = {s: p for s, p in STOCKS.items()}


class StockPriceProducer(BaseProducer):
    """Produces simulated stock price events with random walk."""

    def __init__(self, bootstrap_servers: str = None, interval: float = 5.0):
        bootstrap_servers = bootstrap_servers or os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        )
        super().__init__(
            bootstrap_servers=bootstrap_servers,
            topic="stock-prices",
        )
        self.interval = interval

    def _generate_price(self, symbol: str) -> StockPriceEvent:
        """Generate a realistic stock price using random walk."""
        global current_prices
        base = STOCKS[symbol]
        current = current_prices[symbol]

        # Random walk: small step with mean reversion
        step = random.gauss(0, base * 0.005)  # 0.5% std dev
        mean_reversion = (base - current) * 0.01  # gentle pull to base
        new_price = current + step + mean_reversion
        new_price = max(new_price, base * 0.7)  # floor at 70% of base
        new_price = min(new_price, base * 1.3)  # ceiling at 130% of base
        current_prices[symbol] = new_price

        previous_close = current
        change_pct = ((new_price - previous_close) / previous_close) * 100

        return StockPriceEvent(
            symbol=symbol,
            price=round(new_price, 4),
            previous_close=round(previous_close, 4),
            change_percent=round(change_pct, 4),
            volume=random.randint(100000, 10000000),
            timestamp=datetime.utcnow(),
        )

    def run(self):
        """Continuously produce stock price events."""
        logger.info(f"Stock producer started — {len(STOCKS)} symbols, {self.interval}s interval")
        try:
            while True:
                for symbol in STOCKS:
                    event = self._generate_price(symbol)
                    self.produce(key=symbol, value=event.model_dump(mode="json"))
                    logger.debug(f"Produced: {symbol} @ ${event.price}")

                self.flush()
                time.sleep(self.interval)
        except KeyboardInterrupt:
            logger.info("Stock producer stopped")
        finally:
            self.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    producer = StockPriceProducer()
    producer.run()
