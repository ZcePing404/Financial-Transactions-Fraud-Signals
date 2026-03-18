import os
import time
from tqdm import tqdm

from pyspark.sql.functions import from_json, col, max, min

from utils.hdfs_utils import hdfs_manager
from utils.spark_utils import SparkManager
from processing.transaction_batch_processor import TransactionBatchProcessor
from processing.shared_processor import SharedProcessor

class BatchTest:
    def __init__(self):
        self.processor = TransactionBatchProcessor(SparkManager(job_type="batch").get_session())
        self.exchange_rate = SharedProcessor.get_exchange_rate()
        self.FILE_NAME = "transactions"

    def start_batch_processing(self, batch_interval_second=10):
        print("Starting batch processing. Press Ctrl+C to stop.")
        try:
            while True:
                self._batch_process(batch_interval_second)
                time.sleep(5)
                
        except KeyboardInterrupt:
            print("\nBatch processor shut down by user.")
        
        except Exception as e:
            print(f"[ERROR] An unexpected error occurred: {e}")

    
    def _batch_process(self, batch_interval_second):
        print("\nChecking HDFS for new data...")
                
        print(f"Processing {self.FILE_NAME}...")
        last_run_time = self.processor.get_last_watermark(self.FILE_NAME)
        raw_df = self.processor.load_curated_data(self.FILE_NAME)

        if raw_df is None:
            print(f"{self.FILE_NAME} is empty.")
            return

        max_curated_time_row = raw_df.agg(max("last_processed_time").alias("max_time")).collect()
        max_curated_time = max_curated_time_row[0]["max_time"]
        if not max_curated_time:
            return

        is_valid = self.processor.compare_timestamp(last_run_time, max_curated_time, batch_interval_second)

        if(is_valid):
            new_data_df = raw_df.filter(col("last_processed_time") > last_run_time)
            new_row_count = new_data_df.count()
                
            print(f"Processing {self.FILE_NAME}... Found {new_row_count} new records.")
            
            # --- (TODO: Step 3 - Apply Universal Enrichments Here) ---
            
            processed_df = new_data_df

            self.processor.save_processed_data(processed_df, self.FILE_NAME)
            self.processor.save_watermark(self.FILE_NAME, max_curated_time)
    

    def preprocess_historical_data(self):
        files_to_process = ["legit_data.json", "fraud_data.json"]

        valid_output_path = hdfs_manager.get_hdfs_url("curated/transactions")
        invalid_output_path = hdfs_manager.get_hdfs_url("curated/invalid_transactions")

        with tqdm(total=len(files_to_process), desc="Reading Historical Data...") as pbar:
            for index, f in enumerate(files_to_process):

                parsed_and_flattened_df = self.processor.parse_and_flatten_batch_dataframe(
                    json_file_path=hdfs_manager.get_hdfs_url(f"ingestion/{f}")
                )

                transformed_df = SharedProcessor.transform_dataframe(parsed_and_flattened_df, self.exchange_rate)
                valid_df, invalid_df = SharedProcessor.check_dataframe_validity(transformed_df)

                write_mode = "overwrite" if index == 0 else "append"

                print(f"Writing {f} to curated folder...")
                valid_df.write \
                    .mode(write_mode) \
                    .parquet(valid_output_path)

                invalid_df.write \
                    .mode(write_mode) \
                    .parquet(invalid_output_path)
                
                parsed_and_flattened_df.unpersist()
                pbar.update(1)

                print(f"Process {f} to processed folder...")
                self._batch_process(0)
            
        print("\nBatch preprocessing complete!")