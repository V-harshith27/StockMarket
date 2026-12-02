import os
import time
from datetime import datetime, timedelta, timezone
import boto3
from botocore.exceptions import BotoCoreError, ClientError, EndpointConnectionError
import pandas as pd
import streamlit as st

st.set_page_config(page_title="Real-Time Stock Market AI Analytics", layout="wide")
st.title("📈 Real-Time Stock Market Analysis (AWS Kinesis + DynamoDB + AI)")


def get_secret_or_env(key: str, default: str | None = None) -> str | None:
    try:
        if key in st.secrets:
            return str(st.secrets[key])
    except Exception:
        pass
    return os.getenv(key, default)


def get_sample_dataframe() -> pd.DataFrame:
    base_time = datetime.now(timezone.utc) - timedelta(minutes=6)
    samples = [
        ("AAPL", 355.45, 1119002),
        ("GOOGL", 272.95, 737853),
        ("MSFT", 489.75, 512518),
        ("AAPL", 356.10, 1124500),
        ("GOOGL", 273.40, 741200),
        ("MSFT", 490.20, 515000),
        ("AAPL", 355.80, 1130100),
        ("GOOGL", 272.50, 745900),
        ("MSFT", 489.90, 518400),
        ("AAPL", 359.25, 1198000),
        ("GOOGL", 273.10, 748000),
        ("MSFT", 490.50, 520100),
    ]
    rows = []
    for i, (sym, price, vol) in enumerate(samples):
        rows.append({
            "symbol": sym,
            "price": float(price),
            "volume": int(vol),
            "timestamp": base_time + timedelta(seconds=30 * i),
        })
    return pd.DataFrame(rows).sort_values("timestamp")


@st.cache_resource
def get_dynamodb_table():
    endpoint_url = get_secret_or_env("AWS_ENDPOINT_URL", "http://localhost:4566")
    region_name = get_secret_or_env("AWS_DEFAULT_REGION", "us-east-1")
    access_key = get_secret_or_env("AWS_ACCESS_KEY_ID")
    secret_key = get_secret_or_env("AWS_SECRET_ACCESS_KEY")

    kwargs = {"region_name": region_name}
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
    if access_key and secret_key:
        kwargs["aws_access_key_id"] = access_key
        kwargs["aws_secret_access_key"] = secret_key
    elif endpoint_url and "localhost" in endpoint_url:
        kwargs["aws_access_key_id"] = "test"
        kwargs["aws_secret_access_key"] = "test"

    dynamodb = boto3.resource("dynamodb", **kwargs)
    return dynamodb.Table(get_secret_or_env("DYNAMODB_TABLE_NAME", "stock-market-data"))


def load_data():
    try:
        table = get_dynamodb_table()
        response = table.scan()
        items = response.get("Items", [])
        if not items:
            return pd.DataFrame(), "empty", None

        df = pd.DataFrame(items)
        df["price"] = df["price"].astype(float)
        df["volume"] = df["volume"].astype(int)
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
        return df.sort_values("timestamp"), "live", None
    except (EndpointConnectionError, ClientError, BotoCoreError, Exception) as exc:
        return get_sample_dataframe(), "fallback", str(exc)


with st.sidebar:
    st.header("Controls")
    auto_refresh = st.toggle("Auto-refresh every 5s", value=False)
    if st.button("Refresh Now", width="stretch"):
        st.rerun()

df, source_mode, err_msg = load_data()

if source_mode == "fallback":
    st.info(
        "DynamoDB endpoint isn't reachable from this environment (common on Streamlit Cloud when using localhost). "
        "Displaying sample data so the dashboard remains interactive."
    )
elif source_mode == "empty":
    st.warning("Connected to DynamoDB, but `stock-market-data` has no rows yet. Start `consumer.py` and `producer.py` to stream data.")

if df.empty:
    st.stop()

symbols = sorted(df["symbol"].unique())
cols = st.columns(len(symbols))

for idx, sym in enumerate(symbols):
    sym_df = df[df["symbol"] == sym].copy()
    sym_df["SMA_5"] = sym_df["price"].rolling(window=5, min_periods=1).mean()
    latest_price = sym_df["price"].iloc[-1]
    latest_sma = sym_df["SMA_5"].iloc[-1]
    dev_pct = ((latest_price - latest_sma) / latest_sma) * 100 if latest_sma else 0.0

    cols[idx].metric(
        label=f"{sym} Live Price (5-Tick SMA: ${latest_sma:.2f})",
        value=f"${latest_price:.2f}",
        delta=f"{dev_pct:.3f}% vs SMA",
    )

st.divider()

st.subheader("Live Multi-Stock Price Stream")
pivot_df = df.pivot_table(index="timestamp", columns="symbol", values="price")
st.line_chart(pivot_df, width="stretch")

st.subheader("AI Moving Average & Anomaly Log (Latest 10 Ticks)")
df["5_Tick_SMA"] = df.groupby("symbol")["price"].transform(
    lambda s: s.rolling(window=5, min_periods=1).mean().round(2)
)
df["Deviation_%"] = (((df["price"] - df["5_Tick_SMA"]) / df["5_Tick_SMA"]) * 100).round(3)
df["AI_Status"] = df["Deviation_%"].apply(
    lambda d: "🚨 ANOMALY" if abs(d) > 0.5 else "✅ Normal"
)

st.dataframe(
    df[["timestamp", "symbol", "price", "5_Tick_SMA", "Deviation_%", "AI_Status"]]
    .tail(10)
    .iloc[::-1],
    width="stretch",
)

if auto_refresh:
    time.sleep(5)
    st.rerun()