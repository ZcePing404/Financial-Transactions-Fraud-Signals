from kafka import KafkaConsumer
import json
from hdfs import InsecureClient

hdfs_client = InsecureClient('http://localhost:9870', user='student')

hdfs_directory = 'raw/transactions'
file_path = f'{hdfs_directory}/transactions.json'

# Create directory if not exists
hdfs_client.makedirs(hdfs_directory)

consumer = KafkaConsumer(
    'transactions_topic',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

buffer = []
batch_size = 10 #100

print("Consumer started...")

# Consume and Write to HDFS
for message in consumer:
    transaction = message.value
    buffer.append(json.dumps(transaction))

    print("Buffered:", buffer)

    if len(buffer) >= batch_size:
        data = "\n".join(buffer) + "\n"

        try:
            # Check if file exists
            if not hdfs_client.status(file_path, strict=False):
                # File does not exist → create it
                hdfs_client.write(
                    file_path,
                    data,
                    encoding='utf-8'
                )
                print(f"Created file and written {batch_size} records to HDFS")

            else:
                # File exists → append
                hdfs_client.write(
                    file_path,
                    data,
                    append=True,
                    encoding='utf-8'
                )
                print(f"Appended {batch_size} records to HDFS")

        except Exception as e:
            print("Error writing to HDFS:", e)

        buffer = []