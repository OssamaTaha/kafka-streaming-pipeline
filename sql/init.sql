-- ============================================
-- Kafka Streaming Pipeline — PostgreSQL Schema
-- ============================================

-- Raw stock prices
CREATE TABLE IF NOT EXISTS stock_prices (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    price NUMERIC(12, 4) NOT NULL,
    volume BIGINT,
    event_timestamp TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX idx_stock_symbol_ts ON stock_prices(symbol, event_timestamp);

-- Weather data
CREATE TABLE IF NOT EXISTS weather_data (
    id SERIAL PRIMARY KEY,
    city VARCHAR(100) NOT NULL,
    temperature NUMERIC(5, 2),
    humidity NUMERIC(5, 2),
    wind_speed NUMERIC(5, 2),
    condition VARCHAR(50),
    event_timestamp TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX idx_weather_city_ts ON weather_data(city, event_timestamp);

-- IoT telemetry
CREATE TABLE IF NOT EXISTS iot_telemetry (
    id SERIAL PRIMARY KEY,
    device_id VARCHAR(50) NOT NULL,
    temperature NUMERIC(5, 2),
    humidity NUMERIC(5, 2),
    pressure NUMERIC(7, 2),
    battery NUMERIC(5, 2),
    event_timestamp TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX idx_iot_device_ts ON iot_telemetry(device_id, event_timestamp);

-- Aggregated stock data (OHLCV)
CREATE TABLE IF NOT EXISTS stock_aggregations (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    open_price NUMERIC(12, 4),
    high_price NUMERIC(12, 4),
    low_price NUMERIC(12, 4),
    close_price NUMERIC(12, 4),
    volume BIGINT,
    trade_count INTEGER,
    calculated_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(symbol, window_start)
);

-- Alerts
CREATE TABLE IF NOT EXISTS alerts (
    id SERIAL PRIMARY KEY,
    alert_type VARCHAR(50) NOT NULL,
    source VARCHAR(50) NOT NULL,
    entity_id VARCHAR(100) NOT NULL,
    message TEXT NOT NULL,
    severity VARCHAR(20) DEFAULT 'WARNING',
    value NUMERIC(20, 4),
    threshold NUMERIC(20, 4),
    event_timestamp TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX idx_alerts_type_ts ON alerts(alert_type, event_timestamp);

-- Dead letter queue
CREATE TABLE IF NOT EXISTS dead_letter_queue (
    id SERIAL PRIMARY KEY,
    topic VARCHAR(100) NOT NULL,
    partition_id INTEGER,
    offset_id BIGINT,
    key VARCHAR(255),
    payload JSONB,
    error_message TEXT,
    failed_at TIMESTAMPTZ DEFAULT NOW()
);

-- Pipeline metrics
CREATE TABLE IF NOT EXISTS pipeline_metrics (
    id SERIAL PRIMARY KEY,
    metric_name VARCHAR(100) NOT NULL,
    metric_value NUMERIC(20, 4),
    recorded_at TIMESTAMPTZ DEFAULT NOW()
);
