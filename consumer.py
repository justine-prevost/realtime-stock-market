# %%
from kafka import KafkaConsumer
from time import sleep
import json
from datetime import datetime, timezone
# UTC = standardization because of different timezone
import uuid
from s3fs import S3FileSystem

# %%
consumer = KafkaConsumer(
    'demo_test',
    bootstrap_servers=['EC2_IP:9092'],
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

# %%
s3 = S3FileSystem()

#%%
buffer = []
batch_size = 100

for message in consumer:
    record = message.value # value=dict_stock
    record['_ingestion_timestamp'] = datetime.now(timezone.utc).isoformat()

    buffer.append(record)

    if len(buffer) >= batch_size:
        now = datetime.now(timezone.utc)

        path = (
            f"s3://kafka-realtime-bucket/"
            f"stock_market/year={now.year}/month={now.month:02d}/day={now.day:02d}/"
            f"batch_{now.strftime('%H%M%S')}_{uuid.uuid4().hex[:8]}.jsonl"
        )

    with s3.open(path, "w") as file:
        for item in buffer:
            file.write(json.dumps(item) + "\n")

    buffer.clear()

# 02d = always 2 numbers so June = 6 -> 06, it's cleaner
# uuid.uuid4().hex = generate an ID and take off the '-'
# We need an id to avoid replacing a file
# jsonl = {"a":1} for each line instead of adding [] around the result
