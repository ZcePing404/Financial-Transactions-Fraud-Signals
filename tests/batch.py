import os
import time
from tqdm import tqdm
from datetime import timedelta

from pyspark.sql.functions import from_json, col, max, min

from utils.hdfs_utils import hdfs_manager
from utils.spark_utils import SparkManager
from processing.transaction_batch_processor import TransactionBatchProcessor
from processing.shared_processor import SharedProcessor

INGESTION_OUTPUT = "ingestion"
CURATED_OUTPUT = "curated/transactions"
INVALID_DF_CURATED_OUTPUT = "curated/invalid_transactions"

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
        raw_df = self.processor.load_curated_data(self.FILE_NAME)
        if raw_df is None:
            print(f"{self.FILE_NAME} is empty.")
            return
        
        last_run_time = self.processor.get_last_watermark(self.FILE_NAME, raw_df)

        print(f"Reading {self.FILE_NAME}...")
        max_time_row = raw_df.agg(max("timestamp").alias("max_time")).collect()
        max_time = max_time_row[0]["max_time"]
        if not max_time:
            return

        is_valid = self.processor.compare_timestamp(last_run_time, max_time, batch_interval_second)

        new_row_count = 0
        if(is_valid):
            target_end_time = last_run_time + timedelta(seconds=batch_interval_second)
            new_data_df = raw_df.filter(
                (col("timestamp") > last_run_time) & 
                (col("timestamp") <= target_end_time)
            )
            new_row_count = new_data_df.count()
                
            print(f"Processing from timestamp {last_run_time} to {target_end_time}... Found {new_row_count} new records.")
            
            if new_row_count > 0:
                enriched_df = self.processor.data_enrich(new_data_df)
                processed_df = self.processor.data_aggregate(enriched_df)
                self.processor.save_processed_data(processed_df, self.FILE_NAME)

            self.processor.save_watermark(self.FILE_NAME, target_end_time)
        
        return new_row_count
    

    def preprocess_historical_data(self):
        files_to_process = ["legit_data.json", "fraud_data.json"]

        valid_output_path = hdfs_manager.get_hdfs_url(CURATED_OUTPUT)
        invalid_output_path = hdfs_manager.get_hdfs_url(INVALID_DF_CURATED_OUTPUT)

        with tqdm(total=len(files_to_process), desc="Reading Historical Data...") as pbar:
            for index, f in enumerate(files_to_process):

                parsed_and_flattened_df = self.processor.parse_and_flatten_batch_dataframe(
                    json_file_path=hdfs_manager.get_hdfs_url(f"{INGESTION_OUTPUT}/{f}")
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

        records = self._batch_process(604800)
        while(records > 0):
            records = self._batch_process(604800)
            
        print("\nBatch preprocessing complete!")