from kafka import KafkaConsumer
import json
from hdfs import InsecureClient

# HDFS setup
hdfs_client = InsecureClient('http://localhost:9870', user='student')
hdfs_client.makedirs('raw/transactions')

# Kafka consumer
consumer = KafkaConsumer(
    'transactions_topic',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

buffer = []
batch_size = 100

print("Consumer started...")

for message in consumer:
    transaction = message.value
    buffer.append(json.dumps(transaction))
 
    if len(buffer) >= batch_size:
        data = "\n".join(buffer) + "\n"

        hdfs_client.write(
            'raw/transactions/transactions.json',
            data,
            append=True,
            encoding='utf-8'
        )

        print(f"Written {batch_size} records to HDFS")
        buffer = []