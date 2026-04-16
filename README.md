# Kafka Streaming Pipeline — Real-Time Data Processing

Production-grade real-time data pipeline with Apache Kafka, demonstrating producer/consumer patterns, windowed aggregation, dead letter queues, and live monitoring.

## Architecture

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  Stock Prices   │     │  Weather API    │     │  IoT Simulator  │
│  (Random Walk)  │     │  (Open-Meteo)   │     │  (Sensor Gen)   │
└────────┬────────┘     └────────┬────────┘     └────────┬────────┘
         │                       │                       │
         └───────────────────────┼───────────────────────┘
                                 ▼
                    ┌────────────────────────┐
                    │    KAFKA PRODUCERS     │
                    │  (3 separate producers)│
                    └────────────┬───────────┘
                                 │
                    ┌────────────▼───────────┐
                    │      KAFKA BROKER      │
                    │  stock-prices (3p)     │
                    │  weather-data (2p)     │
                    │  iot-telemetry (4p)    │
                    │  alerts | agg | dlq    │
                    └────────────┬───────────┘
                                 │
              ┌──────────────────┼──────────────────┐
              ▼                  ▼                  ▼
     ┌────────────────┐ ┌────────────────┐ ┌────────────────┐
     │  Aggregation   │ │ Alert Engine   │ │ PostgreSQL     │
     │  (OHLCV 5min)  │ │ (Thresholds)   │ │ Sink           │
     └────────────────┘ └────────────────┘ └────────────────┘
                                 │
                    ┌────────────▼───────────┐
                    │   Streamlit Dashboard   │
                    │  Real-time monitoring   │
                    └────────────────────────┘
```

## Quick Start

```bash
git clone https://github.com/OssamaTaha/kafka-streaming-pipeline.git
cd kafka-streaming-pipeline
docker compose up -d

# Kafka UI: localhost:9092
# PostgreSQL: localhost:5433
# Dashboard: http://localhost:8501
```

## Key Features

- **3 Producers**: Stock prices (random walk), Weather (Open-Meteo API), IoT simulator
- **3 Consumers**: Windowed OHLCV aggregation, Threshold alerting, PostgreSQL sink
- **Dead Letter Queue**: Failed messages captured for inspection
- **6 Kafka Topics**: Strategic partitioning by message key
- **Real-time Dashboard**: Auto-refreshing Streamlit UI
- **Pydantic Schemas**: Validated message formats
- **Docker Compose**: One-command full stack

## Tech Stack

| Component | Technology |
|-----------|-----------|
| Streaming | Apache Kafka + Zookeeper |
| Containerization | Docker Compose |
| Producers/Consumers | Python, kafka-python |
| Database | PostgreSQL 15 |
| Dashboard | Streamlit |
| Schema Validation | Pydantic |

## License

MIT — Built by [Ossama Taha](https://github.com/OssamaTaha)
