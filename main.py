import os
import sys

from ingestion.transaction_producer import TransactionProducer
from ingestion.transaction_consumer import TransactionConsumer

from tests.ingestion import IngestionTest
from tests.stream import StreamTest
from tests.batch import BatchTest
from tests.analysis import AnalysisTest

from tests.mongoquery import ReportView


def producer():
    TransactionProducer(
        bootstrap_servers="localhost:9092",
        file_path=os.path.join(os.path.dirname(__file__), "ingestion/dataset/transactions.json"),
        delay_seconds=0.001
    ).start_streaming()

def consumer(topic_name):
    topic_mapping = {
        "usa": "usa-transactions",
        "sg": "singapore-transactions",
        "legit": "legit-transactions",
        "fraud": "fraud-transactions"
    }
    
    selected_topic = topic_mapping.get(topic_name)
    if not selected_topic:
        print(f"Invalid topic choice. Choose from: {list(topic_mapping.keys())}")
        return

    TransactionConsumer(
        bootstrap_servers="localhost:9092",
        topic_name=selected_topic,
        hdfs_directory="ingestion",
        hdfs_filename=f"{topic_name}_data.json"
    ).start_streaming()

def stream():
    StreamTest().start_streaming_process()

def batch():
    BatchTest().start_batch_processing(day=1)
    
def analysis():
    AnalysisTest().menu()

def report():
    from processing.mongo_repo import MongoRepository
    repo = MongoRepository(collection_name = "fraud_analysis")
    view = ReportView(repo)
    view.display_menu_loop()

def setup():
    IngestionTest().setup()
    BatchTest().preprocess_historical_data()
    BatchTest().start_batch_processing(day=7, loop=3)
    BatchTest().start_batch_processing(day=5, loop=1)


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
        if len(sys.argv) < 3:
            print("Please specify a topic for the consumer: usa, sg, legit, or fraud")
        else:
            consumer(sys.argv[2])
    elif command == "stream":
        stream()
    elif command == "batch":
        batch()
    elif command == "analysis":
        analysis()
    elif command == "report" :
        report()
    else:
        print(f"Unknown command: {command}")