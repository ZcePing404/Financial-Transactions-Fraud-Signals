import time
from tqdm import tqdm

from utils.hdfs_utils import hdfs_manager
from utils.spark_utils import SparkManager
from processing.transaction_batch_processor import TransactionBatchProcessor
from processing.shared_processor import SharedProcessor

class BatchTest:
    def __init__(self):
        self.processor = TransactionBatchProcessor(SparkManager(job_type="batch").get_session())
        self.exchange_rate = SharedProcessor.get_exchange_rate()

    def run_batch(self):
        print("Starting batch processing. Press Ctrl+C to stop.")
        try:
            while True:
                self.processor.start_batch_processing(batch_interval_second=30)
                time.sleep(5)
                
        except KeyboardInterrupt:
            print("\nBatch processor shut down by user.")
    

    def preprocess_historical_data(self):
        files_to_process = ["usa_data.json", "sg_data.json", "legit_data.json", "fraud_data.json"]

        with tqdm(total=len(files_to_process), desc="Batch Preprocessing Historical Data...") as pbar:
            for f in files_to_process:
                print(f"Processing {f}...")
                
                parsed_and_flattened_df = self.processor.parse_and_flatten_batch_dataframe(
                    json_file_path=hdfs_manager.get_hdfs_url(f"ingestion/{f}")
                )
                
                valid_df, invalid_df = SharedProcessor.check_dataframe_validity(parsed_and_flattened_df)
                final_df = SharedProcessor.transform_dataframe(valid_df, self.exchange_rate)

                folder_name = f.replace(".json", "")
                valid_output_path = hdfs_manager.get_hdfs_url(f"curated/{folder_name}")
                invalid_output_path = hdfs_manager.get_hdfs_url(f"curated/invalid_{folder_name}")

                invalid_df.write \
                    .mode("overwrite") \
                    .parquet(invalid_output_path)
                
                final_df.write \
                    .mode("overwrite") \
                    .parquet(valid_output_path)
                
                pbar.update(1)
                
        print("Batch preprocessing complete!")