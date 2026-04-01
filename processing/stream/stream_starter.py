from tqdm import tqdm

from utils.spark_utils import SparkManager
from processing.stream.transaction_stream_processor import TransactionStreamProcessor
from processing.shared_processor import SharedProcessor

from utils.hdfs_utils import hdfs_manager

from storage.mongodb_repository import MongoDBRepository
from storage.neo4j_repository import Neo4jRepository
from utils.config.hdfs_config import *
from utils.config.neo4j_config import *
from utils.config.mongdb_config import *
from utils.config.kafka_config import *


class StreamStarter:
    def __init__(self):
        self.spark_manager = SparkManager()
        self.mongo_repo = MongoDBRepository(MONGODB_URI, MONGODB_DATABASE, MONGODB_COLLECTION)
        self.neo4j_repo = Neo4jRepository(NEO4J_URI, NEO4J_USER, NEO4J_PASSWORD)
        self.processor = TransactionStreamProcessor(
            spark_session=self.spark_manager.get_session(), 
            kafka_bootstrap_servers=KAFKA_BOOTSTRAP
            )
        self.exchange_rate = SharedProcessor.get_exchange_rate()
        
    
    def start_streaming_process(self):
        print("Starting stream processing. Press Ctrl+C to stop.")

        try:
            raw_stream = self.processor.read_from_kafka(TOPICS)
            parsed_and_flattened_df = self.processor.parse_and_flatten_stream_dataframe(raw_stream)
            valid_df, invalid_df = SharedProcessor.check_dataframe_validity(parsed_and_flattened_df)

            save_invalid_df = self.processor.write_to_hadoop(
                save_format="json", 
                df=invalid_df, 
                output_path=CURATED_INVALID_PATH, 
                checkpoint_path=CURATED_INVALID_CHECKPOINT
                )

            transformed_df = SharedProcessor.transform_dataframe(valid_df, self.exchange_rate)
            final_df = self.processor.data_enrich(transformed_df)
            
            display_df = self.processor.shrink_df_for_display(final_df)

            query = self.processor.write_to_hadoop(
                save_format="parquet", 
                df=final_df, 
                output_path=CURATED_TRANSACTION_PATH, 
                checkpoint_path=CURATED_CHECKPOINT_PATH
                )
            
            
            mongo_query = self.mongo_repo.write_stream(
                df = final_df,
                checkpoint_path = MONGO_CHECKPOINT
            )

            neo4j_query = self.neo4j_repo.write_stream(
                df=final_df,
                checkpoint_path=NEO4J_CHECKPOINT
            )
            
            display = self.processor.display_to_screen(
                df=display_df, 
                checkpoint_path=DISPLAY_CHECKPOINT
                )
            
            self.spark_manager.get_session().streams.awaitAnyTermination()

        except KeyboardInterrupt:
            print("\nStopping all streaming queries...")
            active_spark = self.spark_manager.get_session()
            for q in active_spark.streams.active:
                q.stop()
        
        except Exception as e:
            print(f"[ERROR] An unexpected error occurred: {e}")
