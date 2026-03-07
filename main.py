import os
import sys

from ingestion.transaction_producer import TransactionProducer
from ingestion.transaction_consumer import TransactionConsumer
from tests.ingestion_test import IngestionTest


def producer():
    TransactionProducer(
        bootstrap_servers="localhost:9092",
        topic_name="transactions_topic",
        delay_seconds=0.2,
        file_path=os.path.join(os.path.dirname(__file__), "ingestion/transactions.json")
    ).start_streaming()

def consumer():
    TransactionConsumer(
        bootstrap_servers="localhost:9092",
        topic_name="transactions_topic",
        hdfs_url='http://localhost:9870',
        hdfs_user="student",
        hdfs_directory="ingestion",
        hdfs_filename="transactions.json"
    ).start_streaming()

def stream():
    # any code
    return 0

def batch():
    # any code
    return 0

def setup():
    IngestionTest().setup()


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Please provide a command: setup, producer, consumer, stream, or batch")
        sys.exit(1)

    command = sys.argv[1]
    if command == "setup":
        setup()
    elif command == "producer":
        producer()
    elif command == "consumer":
        consumer()
    elif command == "stream":
        stream()
    elif command == "batch":
        batch()
    else:
        print(f"Unknown command: {command}")