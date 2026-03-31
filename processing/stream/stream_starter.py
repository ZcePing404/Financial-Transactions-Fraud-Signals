from tqdm import tqdm

from utils.spark_utils import SparkManager
from processing.stream.transaction_stream_processor import TransactionStreamProcessor
from processing.shared_processor import SharedProcessor

from utils.hdfs_utils import hdfs_manager

from storage.mongodb_repository import MongoDBRepository
from processing.neo4j.neo4j_writer import Neo4jWriter

KAFKA_BOOTSTRAP = "localhost:9092"
TOPICS = "usa-transactions,singapore-transactions,legit-transactions,fraud-transactions"
HADOOP_OUTPUT = "curated/transactions"
INVALID_DF_HADOOP_OUTPUT = "curated/invalid_transactions"
CHECKPOINT_DIR = "checkpoints/curated/streaming_job"
INVALID_CHECKPOINT = "checkpoints/curated/invalid_transactions"
DISPLAY_CHECKPOINT = "checkpoints/curated/display_job"

NEO4J_CHECKPOINT = "checkpoints/curated/neo4j_job"
NEO4J_URI = "neo4j+s://84d82a39.databases.neo4j.io"
NEO4J_USER = "84d82a39"
NEO4J_PASSWORD = "oDLcMOW4HL-7-EM1hKo0xil_qWKuQO0J9Vs3UHK7juI"

class StreamStarter:
    def __init__(self):
        self.spark_manager = SparkManager()
        self.mongo_repo = MongoDBRepository(collection_name="fraud_analysis")
        self.processor = TransactionStreamProcessor(
            spark_session=self.spark_manager.get_session(), 
            kafka_bootstrap_servers=KAFKA_BOOTSTRAP
            )
        self.exchange_rate = SharedProcessor.get_exchange_rate()
        
    
    def start_streaming_process(self):
        print("Starting stream processing. Press Ctrl+C to stop.")

        neo4j_writer = Neo4jWriter(NEO4J_URI, NEO4J_USER, NEO4J_PASSWORD)

        try:
            raw_stream = self.processor.read_from_kafka(TOPICS)
            parsed_and_flattened_df = self.processor.parse_and_flatten_stream_dataframe(raw_stream)
            valid_df, invalid_df = SharedProcessor.check_dataframe_validity(parsed_and_flattened_df)

            save_invalid_df = self.processor.write_to_hadoop(
                save_format="json", 
                df=invalid_df, 
                output_path=hdfs_manager.get_hdfs_url(INVALID_DF_HADOOP_OUTPUT), 
                checkpoint_path=hdfs_manager.get_hdfs_url(INVALID_CHECKPOINT)
                )

            final_df = SharedProcessor.transform_dataframe(valid_df, self.exchange_rate)
            
            display_df = self.processor.shrink_df_for_display(final_df)

            
            
            query = self.processor.write_to_hadoop(
                save_format="parquet", 
                df=final_df, 
                output_path=hdfs_manager.get_hdfs_url(HADOOP_OUTPUT), 
                checkpoint_path=hdfs_manager.get_hdfs_url(CHECKPOINT_DIR)
                )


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
                df = selected_df,
                checkpoint_path = hdfs_manager.get_hdfs_url("checkpoints/mongo_atlas")
            )

            neo4j_query = final_df.writeStream \
                .foreachBatch(neo4j_writer) \
                .option("checkpointLocation", hdfs_manager.get_hdfs_url(NEO4J_CHECKPOINT)) \
                .outputMode("append") \
                .start()
            
            display = self.processor.display_to_screen(
                df=display_df, 
                checkpoint_path=hdfs_manager.get_hdfs_url(DISPLAY_CHECKPOINT)
                )
            
            self.spark_manager.get_session().streams.awaitAnyTermination()

        except KeyboardInterrupt:
            print("\nStopping all streaming queries...")
            active_spark = self.spark_manager.get_session()
            for q in active_spark.streams.active:
                q.stop()
        
        except Exception as e:
            print(f"[ERROR] An unexpected error occurred: {e}")
