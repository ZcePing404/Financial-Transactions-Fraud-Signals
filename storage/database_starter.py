# Author: Lim Wei He

from utils.spark_utils import SparkManager
from storage.mongodb_repository import MongoDBRepository
from storage.neo4j_repository import Neo4jRepository

from utils.config.hdfs_config import *
from utils.config.mongdb_config import *
from utils.config.neo4j_config import *

class DatabaseStarter:
    def __init__(self):
        self.spark_manager = SparkManager(app_name="Database_Writer", job_type="stream")
        self.spark = self.spark_manager.get_session()

        self.mongo_repo = MongoDBRepository(MONGODB_URI, MONGODB_DATABASE, MONGODB_COLLECTION)
        self.neo4j_repo = Neo4jRepository(NEO4J_URI, NEO4J_USER, NEO4J_PASSWORD)

    def start_database_writing(self):
        print("Starting Database Writing... Press Ctrl+C to stop.")
        try:
            self.mongo_repo.write_to_database(self.spark, CURATED_TRANSACTION_PATH, MONGO_CHECKPOINT)
            self.neo4j_repo.write_to_database(self.spark, CURATED_TRANSACTION_PATH, NEO4J_CHECKPOINT)

            self.spark.streams.awaitAnyTermination()
    
        except KeyboardInterrupt:
            print("\nStopping all streaming writers safely...")
            for q in self.spark.streams.active:
                q.stop()
        
        except Exception as e:
            print(f"[ERROR] An unexpected error occurred: {e}")

        finally:
            print("Database writing process terminated.")