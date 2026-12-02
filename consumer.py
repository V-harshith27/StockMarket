import json
import time
import boto3
from decimal import Decimal

ENDPOINT = 'http://localhost:4566'
creds = {'endpoint_url': ENDPOINT, 'region_name': 'us-east-1', 'aws_access_key_id': 'test', 'aws_secret_access_key': 'test'}

kinesis = boto3.client('kinesis', **creds)
s3 = boto3.client('s3', **creds)
dynamodb = boto3.resource('dynamodb', **creds)
table = dynamodb.Table('stock-market-data')

STREAM_NAME = 'stock-market-stream'
BUCKET_NAME = 'stock-market-raw-data'
price_history = {}

# Get Kinesis Shard Iterator
shard_id = kinesis.describe_stream(StreamName=STREAM_NAME)['StreamDescription']['Shards'][0]['ShardId']
iterator = kinesis.get_shard_iterator(StreamName=STREAM_NAME, ShardId=shard_id, ShardIteratorType='LATEST')['ShardIterator']

print("Listening to Kinesis stream for real-time AI analysis...")
while True:
    out = kinesis.get_records(ShardIterator=iterator, Limit=10)
    iterator = out['NextShardIterator']

    for record in out['Records']:
        data = json.loads(record['Data'].decode('utf-8'))
        sym, price = data['symbol'], data['price']

        # 1. Archive raw JSON to S3
        s3_key = f"raw/{sym}/{data['timestamp'].replace(':', '-')}.json"
        s3.put_object(Bucket=BUCKET_NAME, Key=s3_key, Body=json.dumps(data))

        # 2. Save to DynamoDB
        table.put_item(Item={
            'symbol': sym,
            'timestamp': data['timestamp'],
            'price': Decimal(str(price)),
            'volume': data['volume']
        })

        # 3. AI Moving Average & Anomaly Detection
        history = price_history.setdefault(sym, [])
        history.append(price)
        if len(history) > 5:
            history.pop(0)
        moving_avg = round(sum(history) / len(history), 2)
        deviation = round(((price - moving_avg) / moving_avg) * 100, 3)

        status = "ANOMALY DETECTED!" if abs(deviation) > 0.5 else "Normal"
        print(f"[{sym}] Price: ${price} | 5-Tick SMA: ${moving_avg} | Dev: {deviation}% -> {status}")

    time.sleep(3)