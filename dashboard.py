import time
import boto3
import pandas as pd
import streamlit as st

st.set_page_config(page_title="Real-Time Stock Market AI Analytics", layout="wide")
st.title("📈 Real-Time Stock Market Analysis (AWS Kinesis + DynamoDB + AI)")

# Connect to LocalStack DynamoDB
dynamodb = boto3.resource(
    'dynamodb',
    endpoint_url='http://localhost:4566',
    region_name='us-east-1',
    aws_access_key_id='test',
    aws_secret_access_key='test'
)
table = dynamodb.Table('stock-market-data')

def load_data():
    response = table.scan()
    items = response.get('Items', [])
    if not items:
        return pd.DataFrame()
    df = pd.DataFrame(items)
    df['price'] = df['price'].astype(float)
    df['volume'] = df['volume'].astype(int)
    df['timestamp'] = pd.to_datetime(df['timestamp'])
    return df.sort_values('timestamp')

placeholder = st.empty()

while True:
    df = load_data()
    with placeholder.container():
        if df.empty:
            st.warning("Waiting for live stock data from Kinesis stream...")
        else:
            symbols = sorted(df['symbol'].unique())
            cols = st.columns(len(symbols))

            # Top KPI Cards per Stock
            for idx, sym in enumerate(symbols):
                sym_df = df[df['symbol'] == sym].copy()
                sym_df['SMA_5'] = sym_df['price'].rolling(window=5, min_periods=1).mean()
                latest_price = sym_df['price'].iloc[-1]
                latest_sma = sym_df['SMA_5'].iloc[-1]
                dev_pct = ((latest_price - latest_sma) / latest_sma) * 100

                cols[idx].metric(
                    label=f"{sym} Live Price (5-Tick SMA: ${latest_sma:.2f})",
                    value=f"${latest_price:.2f}",
                    delta=f"{dev_pct:.3f}% vs SMA"
                )

            st.divider()

            # Interactive Live Price Trend Chart
            st.subheader("Live Multi-Stock Price Stream")
            pivot_df = df.pivot_table(index='timestamp', columns='symbol', values='price')
            st.line_chart(pivot_df)

            # Moving Average & Anomaly Detection Table
            st.subheader("AI Moving Average & Anomaly Log (Latest 10 Ticks)")
            df['5_Tick_SMA'] = df.groupby('symbol')['price'].transform(
                lambda s: s.rolling(window=5, min_periods=1).mean().round(2)
            )
            df['Deviation_%'] = (((df['price'] - df['5_Tick_SMA']) / df['5_Tick_SMA']) * 100).round(3)
            df['AI_Status'] = df['Deviation_%'].apply(
                lambda d: "🚨 ANOMALY" if abs(d) > 0.5 else "✅ Normal"
            )
            st.dataframe(
                df[['timestamp', 'symbol', 'price', '5_Tick_SMA', 'Deviation_%', 'AI_Status']].tail(10).iloc[::-1],
                use_container_width=True
            )

    time.sleep(5)