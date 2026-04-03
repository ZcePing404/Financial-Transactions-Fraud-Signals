# Author: Lim Wei He, Lo Zhen Hao, Chai Jing Yi, Isaac Kuan, Tee Zce Ping

import os
import sys

from ingestion.transaction_producer import TransactionProducer
from ingestion.transaction_consumer import TransactionConsumer
from storage.database_starter import DatabaseStarter
from storage.mongodb_repository import MongoDBRepository
from storage.neo4j_repository import Neo4jRepository

from ingestion.setup_starter import SetupStarter
from processing.batch.batch_starter import BatchStarter
from processing.batch.analysis_starter import AnalysisStarter
from processing.stream.stream_starter import StreamStarter
from processing.mongodb.mongo_report_starter import MongoReportStarter
from processing.neo4j.neo4j_report_starter import Neo4jReportStarter

from utils.config.hdfs_config import *
from utils.config.local_config import *
from utils.config.kafka_config import *
from utils.config.mongdb_config import *
from utils.config.neo4j_config import *

def producer():
    TransactionProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        file_path=DEMO_TRANSACTION_PATH,
        delay_seconds=0.001
    ).start_streaming()

def consumer(topic_name):
    topic_mapping = TOPICS_DICT
    
    selected_topic = topic_mapping.get(topic_name)
    if not selected_topic:
        print(f"Invalid topic choice. Choose from: {list(topic_mapping.keys())}")
        return

    TransactionConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        topic_name=selected_topic,
        hdfs_directory=HDFS_INGESTION_PATH,
        hdfs_filename=f"{topic_name}_data.json"
    ).start_streaming()

def stream():
    StreamStarter().start_streaming_process()

def batch():
    BatchStarter().start_batch_processing(day=1)

def write_to_database():
    DatabaseStarter().start_database_writing()

def analysis():
    AnalysisStarter().menu()

def mongodb_report():
    repo = MongoDBRepository(collection_name = "fraud_analysis")
    view = MongoReportStarter(repo)
    view.display_menu_loop()

def neo4j_report():
    repo = Neo4jRepository()
    view = Neo4jReportStarter(repo)
    view.display_menu_loop()

def setup():
    SetupStarter().setup()
    BatchStarter().preprocess_historical_data()
    BatchStarter().start_batch_processing(day=7, loop=4)


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Missing command: [setup, producer, consumer, stream, batch, database, analysis, mongodb, neo4j]")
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
    elif command == "neo4j":
        neo4j_report()
    elif command == "database":
        write_to_database()
    else:
        print(f"Unknown command: {command}")