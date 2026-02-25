from kafka import KafkaProducer
import json
import time
import os

TOPIC_NAME = "transactions_topic"
BOOTSTRAP_SERVERS = "localhost:9092"

def run_producer():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all',                # ensure data is committed
        retries=3                  # retry on failure
    )

    file_path = os.path.join(os.path.dirname(__file__), "transactions.json")

    with open(file_path) as f:
        for line in f:
            producer.send(TOPIC_NAME, json.loads(line))
            print("Sent:", line.strip())
            time.sleep(0.2)  # simulate streaming

    producer.flush()
    print("Finished sending data.")

if __name__ == "__main__":
    run_producer()