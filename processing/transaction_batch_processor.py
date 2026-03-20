from datetime import datetime, timedelta
import os
from pyspark.sql.functions import from_json, col, max, min, sum, avg, count, to_timestamp, to_date, hour, dayofweek, when, collect_set, size
from pyspark.sql.window import Window

from processing.shared_processor import SharedProcessor
from processing.transaction_schema import TransactionSchema
from utils.hdfs_utils import hdfs_manager

class TransactionBatchProcessor:
    def __init__(self, spark_session):
        self.spark = spark_session
        self.curated_dir = hdfs_manager.get_hdfs_url("curated")
        self.processed_dir = hdfs_manager.get_hdfs_url("processed")
        self.checkpoint_dir = hdfs_manager.get_hdfs_url("checkpoints/processed")

        self.full_schema = TransactionSchema.get_full_schema()
        self.velocity_schema = TransactionSchema.get_vel_schema()

    def load_curated_data(self, dataset_name):
        path = os.path.join(self.curated_dir, f"{dataset_name}/*.parquet")
        try:
            return self.spark.read.parquet(path)
        except Exception as e:
            return None
    
    def save_processed_data(self, df, output_file):
        output_path = os.path.join(self.processed_dir, output_file)
        print(f"Saving processed data to: {output_path}")
        df.write \
            .mode("append") \
            .parquet(output_path)
        
    def get_last_watermark(self, filename, curated_df):
        try:
            checkpoint_df = self.spark.read.parquet(os.path.join(self.checkpoint_dir, f"{filename}/*.parquet"))
            last_time = checkpoint_df.collect()[0]["last_transaction_time"] 
            return last_time
        except Exception:
            min_time_row = curated_df.select(min(col("timestamp").cast("timestamp")).alias("min_time")).collect()
            min_time = min_time_row[0]["min_time"]
            initial_watermark = min_time - timedelta(seconds=1)
            return initial_watermark

    def save_watermark(self, filename, new_time):
        time_df = self.spark.createDataFrame([(new_time,)], ["last_transaction_time"])
        time_df = time_df.withColumn("last_transaction_time", col("last_transaction_time").cast("timestamp"))
        time_df.write.mode("overwrite").parquet(os.path.join(self.checkpoint_dir, filename))


    def compare_timestamp(self, old_time, latest_time, interval_second):
        # old_time_dt = datetime.strptime(old_time, "%Y-%m-%d %H:%M:%S")
        # latest_time_dt = datetime.strptime(latest_time, "%Y-%m-%d %H:%M:%S")

        time_gap_seconds = (latest_time - old_time).total_seconds()
        if time_gap_seconds <= interval_second:
            print(f"Time gap {time_gap_seconds}s < {interval_second}s. Skipped processing...\n")
            return False
        else:
            print(f"Time gap {time_gap_seconds}s > {interval_second}s. Processing...")
            return True

    def parse_and_flatten_batch_dataframe(self, json_file_path):
        raw_df = self.spark.read.text(json_file_path)
        return SharedProcessor.parse_and_flatten(raw_df, self.full_schema, self.velocity_schema)
    
    def data_enrich(self, df):
        enriched_df = df \
            .withColumn("transaction_date", to_date(col("timestamp"))) \
            .withColumn("transaction_hour", hour(col("timestamp"))) \
            .withColumn("day_of_week", dayofweek(col("timestamp"))) \
            .withColumn("weekend_transaction", when(col("day_of_week").isin([1, 7]), True).otherwise(False)) \
            .withColumn("is_night_time", when((col("transaction_hour") >= 0) & (col("transaction_hour") <= 5), True).otherwise(False))
            
        return enriched_df
    
    def data_aggregate(self, df):
        customer_daily_window = Window.partitionBy("customer_id", "transaction_date")

        agg_df = df \
            .withColumn("daily_transaction_count", count("transaction_id").over(customer_daily_window)) \
            .withColumn("daily_spend_total", sum("amount_usd").over(customer_daily_window)) \
            .withColumn("daily_spend_avg", avg("amount_usd").over(customer_daily_window)) \
            .withColumn("daily_unique_ips", size(collect_set("ip_address").over(customer_daily_window)))
            
        return agg_df

