"""
Kafka Streaming Pipeline — Real-Time Dashboard (Demo Mode)
Deployed on Streamlit Community Cloud

Source: https://github.com/OssamaTaha/kafka-streaming-pipeline
Full pipeline runs via Docker Compose locally — this dashboard shows
the real-time monitoring interface with simulated data for portfolio demonstration.
"""
import streamlit as st
import pandas as pd
import random
from datetime import datetime, timedelta

st.set_page_config(
    page_title="Kafka Streaming Monitor",
    page_icon="⚡",
    layout="wide",
)

st.title("Kafka Streaming Pipeline")
st.caption("Real-Time Data Processing with Apache Kafka")
st.caption("[GitHub Repository](https://github.com/OssamaTaha/kafka-streaming-pipeline)")

st.info(
    "**Demo Mode** — This dashboard shows the monitoring interface for the "
    "Kafka Streaming Pipeline project. The full stack runs locally via "
    "`docker compose up`. Data shown is simulated for portfolio demonstration.",
    icon="ℹ️",
)


# ── Mock Data ──
@st.cache_data
def generate_data():
    now = datetime.utcnow()

    # Stock prices
    stocks = ["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA", "META", "NVDA", "JPM"]
    base_prices = {"AAPL": 178.5, "GOOGL": 141.8, "MSFT": 378.9, "AMZN": 178.25,
                   "TSLA": 175.3, "META": 485.6, "NVDA": 820.4, "JPM": 195.7}

    stock_rows = []
    for symbol in stocks:
        price = base_prices[symbol]
        for i in range(100):
            t = now - timedelta(seconds=i * 5)
            price += random.gauss(0, price * 0.003)
            stock_rows.append({"symbol": symbol, "price": round(price, 2),
                               "timestamp": t, "volume": random.randint(100000, 5000000)})
    stock_df = pd.DataFrame(stock_rows)

    # Weather
    cities = ["Cairo", "Dubai", "Riyadh", "Amman", "London"]
    weather_rows = []
    for city in cities:
        weather_rows.append({
            "city": city,
            "temperature": round(random.uniform(15, 42), 1),
            "humidity": round(random.uniform(20, 90), 1),
            "wind_speed": round(random.uniform(5, 45), 1),
            "condition": random.choice(["Clear", "Partly Cloudy", "Overcast", "Rain"]),
        })
    weather_df = pd.DataFrame(weather_rows)

    # IoT devices
    devices = [f"sensor-{loc}-{i:02d}" for loc in ["warehouse", "cold", "outdoor", "server", "production"] for i in range(1, 3)]
    iot_rows = []
    for d in devices[:8]:
        iot_rows.append({
            "device_id": d,
            "temperature": round(random.uniform(18, 45), 1),
            "humidity": round(random.uniform(30, 85), 1),
            "pressure": round(random.uniform(1000, 1025), 1),
            "battery": round(random.uniform(10, 100), 1),
        })
    iot_df = pd.DataFrame(iot_rows)

    # Alerts
    alert_types = ["stock_price_spike", "extreme_temperature", "iot_high_temperature", "low_battery", "high_wind"]
    alerts = []
    for i in range(15):
        t = now - timedelta(minutes=i * 12)
        alerts.append({
            "alert_type": random.choice(alert_types),
            "entity_id": random.choice(stocks + cities + devices[:8]),
            "message": random.choice([
                "Stock NVDA moved 6.2% (threshold: 5.0%)",
                "High temperature in Cairo: 43.2°C",
                "Device sensor-server-01 temp: 52.1°C",
                "Device sensor-outdoor-02 battery: 12.3%",
                "High wind speed in London: 85.2 km/h",
            ]),
            "severity": random.choice(["WARNING", "WARNING", "WARNING", "CRITICAL"]),
            "timestamp": t,
        })
    alerts_df = pd.DataFrame(alerts)

    # Topic stats
    topics = {
        "stock-prices": {"partitions": 3, "msgs_sec": round(random.uniform(800, 1500), 0), "total": 145230},
        "weather-data": {"partitions": 2, "msgs_sec": round(random.uniform(1, 5), 1), "total": 8420},
        "iot-telemetry": {"partitions": 4, "msgs_sec": round(random.uniform(3000, 8000), 0), "total": 892450},
        "alerts": {"partitions": 1, "msgs_sec": round(random.uniform(0, 3), 1), "total": 342},
        "stock-prices-agg": {"partitions": 2, "msgs_sec": round(random.uniform(1, 8), 1), "total": 12450},
        "dlq": {"partitions": 1, "msgs_sec": 0, "total": 3},
    }

    return stock_df, weather_df, iot_df, alerts_df, topics, base_prices


stock_df, weather_df, iot_df, alerts_df, topics, base_prices = generate_data()

# ── Sidebar ──
page = st.sidebar.radio("Navigation", ["Overview", "Stocks", "Weather", "IoT Sensors", "Alerts", "Kafka Topics"])

# ── Overview ──
if page == "Overview":
    st.header("Pipeline Overview")

    col1, col2, col3, col4 = st.columns(4)
    total_msgs = sum(t["total"] for t in topics.values())
    total_rate = sum(t["msgs_sec"] for t in topics.values())
    col1.metric("Total Messages", f"{total_msgs:,}")
    col2.metric("Throughput", f"{total_rate:,.0f} msgs/sec")
    col3.metric("Active Topics", len(topics))
    col4.metric("Active Alerts", len(alerts_df[alerts_df["severity"] == "CRITICAL"]))

    st.divider()

    # Topic summary
    st.subheader("Kafka Topics")
    topic_data = pd.DataFrame([
        {"Topic": k, "Partitions": v["partitions"], "msgs/sec": v["msgs_sec"], "Total": v["total"]}
        for k, v in topics.items()
    ])
    st.dataframe(topic_data, use_container_width=True, hide_index=True)

    st.divider()

    # Recent alerts
    st.subheader("Recent Alerts")
    for _, row in alerts_df.head(5).iterrows():
        icon = "🔴" if row["severity"] == "CRITICAL" else "🟡"
        st.markdown(f"{icon} **{row['alert_type']}** — {row['message']}")

# ── Stocks ──
elif page == "Stocks":
    st.header("Stock Price Stream")

    selected = st.selectbox("Select Symbol", list(base_prices.keys()))
    filtered = stock_df[stock_df["symbol"] == selected].sort_values("timestamp")

    col1, col2 = st.columns([2, 1])
    with col1:
        st.subheader(f"{selected} Price (Last 500s)")
        st.line_chart(filtered.set_index("timestamp")["price"])
    with col2:
        st.subheader("Current Prices")
        latest = stock_df.sort_values("timestamp").groupby("symbol").first().reset_index()
        for _, row in latest.iterrows():
            base = base_prices[row["symbol"]]
            change = ((row["price"] - base) / base) * 100
            arrow = "🟢" if change >= 0 else "🔴"
            st.metric(f"{arrow} {row['symbol']}", f"${row['price']:.2f}", f"{change:+.2f}%")

# ── Weather ──
elif page == "Weather":
    st.header("Weather Stream")
    for _, row in weather_df.iterrows():
        icon = {"Clear": "☀️", "Partly Cloudy": "⛅", "Overcast": "☁️", "Rain": "🌧️"}.get(row["condition"], "🌤️")
        st.markdown(
            f"{icon} **{row['city']}** — {row['temperature']}°C | "
            f"💧 {row['humidity']}% | 💨 {row['wind_speed']} km/h | {row['condition']}"
        )

# ── IoT Sensors ──
elif page == "IoT Sensors":
    st.header("IoT Telemetry Stream")

    for _, row in iot_df.iterrows():
        col1, col2, col3, col4 = st.columns(4)
        temp_color = "🔴" if row["temperature"] > 40 else ("🟡" if row["temperature"] > 35 else "🟢")
        bat_color = "🔴" if row["battery"] < 20 else ("🟡" if row["battery"] < 50 else "🟢")
        col1.metric(f"{temp_color} {row['device_id']}", f"{row['temperature']}°C")
        col2.metric("Humidity", f"{row['humidity']}%")
        col3.metric("Pressure", f"{row['pressure']} hPa")
        col4.metric(f"{bat_color} Battery", f"{row['battery']}%")

# ── Alerts ──
elif page == "Alerts":
    st.header("Alert Stream")

    severities = st.multiselect("Filter", ["CRITICAL", "WARNING"], default=["CRITICAL", "WARNING"])
    filtered = alerts_df[alerts_df["severity"].isin(severities)]

    for _, row in filtered.iterrows():
        icon = "🔴" if row["severity"] == "CRITICAL" else "🟡"
        ts = row["timestamp"].strftime("%H:%M:%S") if isinstance(row["timestamp"], datetime) else str(row["timestamp"])[:8]
        st.markdown(f"{icon} **[{ts}]** `{row['alert_type']}` — {row['message']}")

# ── Kafka Topics ──
elif page == "Kafka Topics":
    st.header("Kafka Topic Metrics")

    for topic, stats in topics.items():
        col1, col2, col3 = st.columns(3)
        col1.metric(f"📦 {topic}", f"{stats['total']:,} total")
        col2.metric("Throughput", f"{stats['msgs_sec']} msgs/sec")
        col3.metric("Partitions", stats["partitions"])

    st.divider()
    st.subheader("Consumer Groups")
    groups = [
        {"Group": "sink-consumer-group", "Lag": random.randint(0, 50), "Members": 3},
        {"Group": "alert-consumer-group", "Lag": random.randint(0, 10), "Members": 1},
        {"Group": "aggregation-consumer-group", "Lag": random.randint(0, 20), "Members": 1},
        {"Group": "dlq-handler-group", "Lag": 0, "Members": 1},
    ]
    st.dataframe(pd.DataFrame(groups), use_container_width=True, hide_index=True)

# ── Footer ──
st.divider()
st.caption(
    "Built by Ossama Taha | "
    "[GitHub](https://github.com/OssamaTaha) | "
    "Tech: Apache Kafka, Docker, Python, PostgreSQL, Streamlit, Pydantic"
)
