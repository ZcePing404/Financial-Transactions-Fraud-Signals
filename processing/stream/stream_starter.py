from tqdm import tqdm

from utils.spark_utils import SparkManager
from processing.stream.transaction_stream_processor import TransactionStreamProcessor
from processing.shared_processor import SharedProcessor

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
            curated_path = CURATED_TRANSACTION_PATH,
            invalid_path = CURATED_INVALID_PATH,
            kafka_bootstrap_servers=KAFKA_BOOTSTRAP
            )
        self.exchange_rate = SharedProcessor.get_exchange_rate()
        
    

    def start_streaming_process(self):
        print("Starting stream processing. Press Ctrl+C to stop.")

        try:
            raw_stream = self.processor.read_from_kafka(TOPICS)
            parsed_and_flattened_df = self.processor.parse_and_flatten_stream_dataframe(raw_stream)
    
            transformed_df = SharedProcessor.transform_dataframe(parsed_and_flattened_df, self.exchange_rate)
            final_df = self.processor.data_enrich(transformed_df)
                
            query = final_df.writeStream \
                .foreachBatch(self.processor.process_and_write) \
                .option("checkpointLocation", CURATED_CHECKPOINT_PATH) \
                .trigger(processingTime="10 seconds") \
                .start()
            
    
            selected_df = final_df.select(
                "transaction_id",
                "customer_id",
                "timestamp",
                "merchant_category",
                "amount_usd",
                "is_fraud",
                "merchant",
                "country"     
            )

            
            mongo_query = self.mongo_repo.write_stream(
                df = final_df,
                checkpoint_path = MONGO_CHECKPOINT
            )

            neo4j_query = self.neo4j_repo.write_stream(
                df=final_df,
                checkpoint_path=NEO4J_CHECKPOINT
            )
                            
            

            self.spark_manager.get_session().streams.awaitAnyTermination()
 
        except KeyboardInterrupt:
            print("\nStopping all streaming queries...")
            active_spark = self.spark_manager.get_session()
            for q in active_spark.streams.active:
                q.stop()
        
        except Exception as e:
            print(f"[ERROR] An unexpected error occurred: {e}")

        finally:
            print("Stream process terminated.")


