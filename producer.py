import json
import time
import boto3
import yfinance as yf

kinesis = boto3.client(
    'kinesis',
    endpoint_url='http://localhost:4566',
    region_name='us-east-1',
    aws_access_key_id='test',
    aws_secret_access_key='test'
)

STREAM_NAME = 'stock-market-stream'
SYMBOLS = ['AAPL', 'GOOGL', 'MSFT']

def get_stock_data(symbol):
    ticker = yf.Ticker(symbol)
    latest = ticker.history(period='1d', interval='1m').iloc[-1]
    return {
        'symbol': symbol,
        'price': round(float(latest['Close']), 2),
        'volume': int(latest['Volume']),
        'timestamp': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
    }

while True:
    for sym in SYMBOLS:
        payload = get_stock_data(sym)
        response = kinesis.put_record(
            StreamName=STREAM_NAME,
            Data=json.dumps(payload),
            PartitionKey=sym
        )
        print(f"Sent to Kinesis [Shard: {response['ShardId']}]:", payload)
    time.sleep(15)