from tqdm import tqdm

from utils.spark_utils import SparkManager
from processing.transaction_stream_processor import TransactionStreamProcessor
from processing.shared_processor import SharedProcessor

from utils.hdfs_utils import hdfs_manager

KAFKA_BOOTSTRAP = "localhost:9092"
TOPICS = "usd-transactions,sgd-transactions,legit-transactions,fraud-transactions"
HADOOP_OUTPUT = "curated/transactions"
INVALID_DF_HADOOP_OUTPUT = "curated/invalid_transactions"
CHECKPOINT_DIR = "checkpoints/streaming_job"
INVALID_CHECKPOINT = "checkpoints/invalid_transactions"
DISPLAY_CHECKPOINT = "checkpoints/display_job"

class StreamTest:
    def __init__(self):
        self.spark_manager = SparkManager()

        # exchange_rate_repository = CurrencyRepository(self.spark_manager.get_session())
        # exchange_rates = exchange_rate_repository.load_rates()

        self.processor = TransactionStreamProcessor(
            spark_session=self.spark_manager.get_session(), 
            kafka_bootstrap_servers=KAFKA_BOOTSTRAP
            )
        
    
    def start_streaming_process(self):
        
        raw_stream = self.processor.read_from_kafka(TOPICS)
        parsed_and_flattened_df = self.processor.parse_and_flatten_stream_dataframe(raw_stream)
        valid_df, invalid_df = SharedProcessor.check_dataframe_validity(parsed_and_flattened_df)

        save_invalid_df = self.processor.write_to_hadoop(
            save_format="parquet", 
            df=invalid_df, 
            output_path=hdfs_manager.get_hdfs_url(INVALID_DF_HADOOP_OUTPUT), 
            checkpoint_path=hdfs_manager.get_hdfs_url(INVALID_CHECKPOINT)
            )

        final_df = SharedProcessor.transform_dataframe(valid_df, self.exchange_rates)
        
        query = self.processor.write_to_hadoop(
            save_format="parquet", 
            df=final_df, 
            output_path=hdfs_manager.get_hdfs_url(HADOOP_OUTPUT), 
            checkpoint_path=hdfs_manager.get_hdfs_url(CHECKPOINT_DIR)
            )
        
        display = self.processor.display_to_screen(
            df=final_df, 
            checkpoint_path=hdfs_manager.get_hdfs_url(DISPLAY_CHECKPOINT)
            )
        
        self.spark_manager.get_session().streams.awaitAnyTermination()
