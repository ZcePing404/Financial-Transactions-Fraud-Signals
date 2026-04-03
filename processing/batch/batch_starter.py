# Author: Lim Wei He

import os
import time
from tqdm import tqdm
from datetime import timedelta

from pyspark.sql.functions import col, max, min, lit

from utils.spark_utils import SparkManager
from processing.batch.transaction_batch_processor import TransactionBatchProcessor
from processing.shared_processor import SharedProcessor
from utils.config.hdfs_config import *
from utils.config.local_config import *

class BatchStarter:
    def __init__(self):
        self.processor = TransactionBatchProcessor(SparkManager(job_type="batch").get_session())
        self.exchange_rate = SharedProcessor.get_exchange_rate()

    def start_batch_processing(self, day=1, loop=0):
        print("Starting batch processing. Press Ctrl+C to stop.")
        try:
            condition = True
            while condition:
                if(loop > 0):
                    loop -= 1
                    condition = loop > 0

                self._batch_process(day)
                # ...
                time.sleep(15)
                
        except KeyboardInterrupt:
            print("\nBatch processor shut down by user.")
        
        except Exception as e:
            print(f"[ERROR] An unexpected error occurred: {e}")

    
    def _batch_process(self, day):            
        print(f"\nReading transaction data...")
        raw_df = self.processor.load_curated_data()
        if raw_df is None:
            print(f"Transaction data is empty.")
            return

        last_run_time = self.processor.get_last_watermark()
        if last_run_time is None:
            min_time_row = raw_df.select(min(col("timestamp").cast("timestamp")).alias("min_time")).collect()
            last_run_time = min_time_row[0]["min_time"]

        start_of_day = last_run_time.replace(hour=0, minute=0, second=0, microsecond=0)
        end_of_day = (start_of_day + timedelta(days=day)) - timedelta(microseconds=1)

        max_time_row = raw_df.agg(max("timestamp").alias("max_time")).collect()
        max_time = max_time_row[0]["max_time"]
        if not max_time:
            return

        new_row_count = 0
        if max_time > end_of_day:
            new_data_df = raw_df.filter(
                (col("timestamp") > start_of_day) & 
                (col("timestamp") <= end_of_day)
            )
            new_row_count = new_data_df.count()
                
            print(f"Processing from day {start_of_day} to {end_of_day}... Found {new_row_count} new records.")
            
            if new_row_count > 0:
                processed_df = self.processor.data_aggregate(new_data_df)

                country_summary, merchant_summary = self.processor.analysis_aggregate(processed_df)

                self.processor.save_processed_data(processed_df, PROCESSED_TRANSACTION_PATH)
                self.processor.save_processed_data(country_summary, PROCESSED_COUNTRY_PATH)
                self.processor.save_processed_data(merchant_summary, PROCESSED_MERCHANT_PATH)

            self.processor.save_watermark(PROCESSED_CHECKPOINT_PATH, end_of_day + timedelta(microseconds=1))
        else:
            print(f"Skipped processing, data timestamp ({max_time}) not enough {day} day.")
        
        return new_row_count
    

    def preprocess_historical_data(self):
        files_to_process = ["legit_data.json", "fraud_data.json"]

        with tqdm(total=len(files_to_process), desc="Reading Historical Data...") as pbar:
            for index, f in enumerate(files_to_process):

                parsed_and_flattened_df = self.processor.parse_and_flatten_batch_dataframe(
                    json_file_path=f"{LOCAL_DATASET_PATH}/{f}"
                )

                transformed_df = SharedProcessor.transform_dataframe(parsed_and_flattened_df, self.exchange_rate)
                final_df = SharedProcessor.data_enrich(transformed_df)
                final_df = final_df.withColumn("is_historical", lit(True))
                valid_df, invalid_df = SharedProcessor.check_dataframe_validity(final_df)

                write_mode = "overwrite" if index == 0 else "append"

                print(f"Writing {f} to curated folder...")
                valid_df.write \
                    .mode(write_mode) \
                    .parquet(CURATED_TRANSACTION_PATH)

                invalid_df.write \
                    .mode(write_mode) \
                    .parquet(CURATED_INVALID_PATH)
                
                parsed_and_flattened_df.unpersist()
                pbar.update(1)
            
        print("\nBatch preprocessing complete!")