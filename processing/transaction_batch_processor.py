from datetime import datetime
import os
from pyspark.sql.functions import from_json, col, max, min

from processing.shared_processor import SharedProcessor
from processing.transaction_schema import TransactionSchema
from utils.hdfs_utils import hdfs_manager

class TransactionBatchProcessor:
    def __init__(self, spark_session):
        self.spark = spark_session
        self.curated_dir = hdfs_manager.get_hdfs_url("curated")
        self.processed_dir = hdfs_manager.get_hdfs_url("processed")
        self.checkpoint_dir = hdfs_manager.get_hdfs_url("checkpoints")

    def load_curated_data(self, dataset_name):
        path = f"{self.curated_dir}/{dataset_name}.parquet"
        print(f"Loading data from: {path}")
        return self.spark.read.parquet(path)
    
    def save_processed_data(self, df, output_path):
        print(f"Saving processed data to: {output_path}")
        df.write \
            .mode("append") \
            .parquet(output_path)
        
    def get_last_watermark(self, filename):
        try:
            checkpoint_df = self.spark.read.parquet(os.path.join(self.checkpoint_dir, filename))
            last_time = checkpoint_df.collect()[0]["last_processed_time"]
            return last_time
        except Exception:
            return "1970-01-01 00:00:00"

    def save_watermark(self, filename, new_time):
        time_df = self.spark.createDataFrame([(new_time,)], ["last_processed_time"])
        time_df.write.mode("overwrite").parquet(os.path.join(self.checkpoint_dir, filename))
    

    def start_batch_processing(self, batch_interval_second=10):
        print("\n[BATCH] Checking HDFS for new data...")
        files = ["usa_data", "sg_data", "legit_data", "fraud_data"]
        
        for file in files:
            print(f"Processing {file}...")
            last_run_time = self.get_last_watermark(file)
            raw_df = self.load_curated_data(file)

            max_curated_time_row = raw_df.agg(max("last_processed_time").alias("max_time")).collect()
            max_curated_time = max_curated_time_row[0]["max_time"]
            if not max_curated_time:
                continue

            is_valid = self._compare_timestamp(last_run_time, max_curated_time, batch_interval_second)

            if(is_valid):
                new_data_df = raw_df.filter(col("last_processed_time") > last_run_time)
                new_row_count = new_data_df.count()
                    
                print(f"Processing {file}... Found {new_row_count} new records.")
                
                # --- (TODO: Step 3 - Apply Universal Enrichments Here) ---
                
                processed_df = new_data_df
                output_folder = os.path.join(self.processed_dir, file)

                self.save_processed_data(processed_df, output_folder)
                self.save_watermark(file, max_curated_time)


    def _compare_timestamp(self, old_time, latest_time, interval_second):
        old_time_dt = datetime.strptime(old_time, "%Y-%m-%d %H:%M:%S")
        latest_time_dt = datetime.strptime(latest_time, "%Y-%m-%d %H:%M:%S")

        time_gap_seconds = (latest_time_dt - old_time_dt).total_seconds()
        
        if time_gap_seconds < interval_second:
            return False
        else:
            return True


    def parse_and_flatten_batch_dataframe(self, json_file_path):
        
        raw_df = self.spark.read.json(json_file_path)
        parsed_df = raw_df.withColumn(
                    "velocity_struct", 
                    from_json(col("velocity_last_hour"), TransactionSchema.get_vel_schema())
                )
        
        flattened_df = (
            parsed_df.drop("velocity_last_hour")
            .withColumn("num_transactions", col("velocity_struct.num_transactions"))
            .withColumn("total_amount", col("velocity_struct.total_amount"))
            .withColumn("unique_merchants", col("velocity_struct.unique_merchants"))
            .withColumn("unique_countries", col("velocity_struct.unique_countries"))
            .withColumn("max_single_amount", col("velocity_struct.max_single_amount"))
            .drop("velocity_struct")
        )

        return flattened_df

