import os

from ingestion.transaction_producer import TransactionProducer
from ingestion.transaction_consumer import TransactionConsumer
from tests.ingestion_test import IngestionTest


def producer():
    TransactionProducer(
        bootstrap_servers="localhost:9092",
        topic_name="transactions_topic",
        delay_seconds=0.2,
        file_path=os.path.join(os.path.dirname(__file__), "transactions.json")
    ).start_streaming()

def consumer():
    TransactionConsumer(
        bootstrap_servers="localhost:9092",
        topic_name="transactions_topic",
        hdfs_url='http://localhost:9870',
        hdfs_user="student",
        hdfs_directory="raw/transactions",
        hdfs_filename="transactions.json"
    ).start_streaming()

def stream():
    # any code
    return 0

def batch():
    # any code
    return 0

def setup():
    IngestionTest.setup()

if __name__ == "__main__":
    stream()