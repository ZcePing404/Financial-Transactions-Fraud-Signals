import os
import sys

from ingestion.transaction_producer import TransactionProducer
from ingestion.transaction_consumer import TransactionConsumer
from storage.mongodb_repository import MongoDBRepository

from ingestion.setup_starter import SetupStarter
from processing.batch.batch_starter import BatchStarter
from processing.batch.analysis_starter import AnalysisStarter
from processing.stream.stream_starter import StreamStarter
from processing.mongodb.mongo_report_starter import MongoReportStarter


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
    StreamStarter().start_streaming_process()

def batch():
    BatchStarter().start_batch_processing(day=1)

def analysis():
    AnalysisStarter().menu()

def mongodb_report():
    repo = MongoDBRepository(collection_name = "fraud_analysis")
    view = MongoReportStarter(repo)
    view.display_menu_loop()

def setup():
    SetupStarter().setup()
    BatchStarter().preprocess_historical_data()
    BatchStarter().start_batch_processing(day=7, loop=4)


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
    elif command == "mongodb":
        mongodb_report()
    else:
        print(f"Unknown command: {command}")