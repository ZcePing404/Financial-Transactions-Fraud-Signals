from datetime import datetime, timedelta
import os
from pyspark.sql.functions import col, max, min, sum, avg, count, date_format, to_date, hour, when, collect_set, size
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

    def load_curated_data(self, file_name):
        path = os.path.join(self.curated_dir, f"{file_name}/*.parquet")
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
        
    def get_last_watermark(self, filename):
        try:
            checkpoint_df = self.spark.read.parquet(os.path.join(self.checkpoint_dir, f"{filename}/*.parquet"))
            last_time = checkpoint_df.collect()[0]["last_transaction_time"] 
            return last_time
        except Exception:
            return None

    def save_watermark(self, filename, new_time):
        time_df = self.spark.createDataFrame([(new_time,)], ["last_transaction_time"])
        time_df = time_df.withColumn("last_transaction_time", col("last_transaction_time").cast("timestamp"))
        time_df.write.mode("overwrite").parquet(os.path.join(self.checkpoint_dir, filename))

    def parse_and_flatten_batch_dataframe(self, json_file_path):
        raw_df = self.spark.read.text(json_file_path)
        return SharedProcessor.parse_and_flatten(raw_df, self.full_schema, self.velocity_schema)
    
    def data_enrich(self, df):
        enriched_df = df \
            .withColumn("transaction_date", to_date(col("timestamp"))) \
            .withColumn("transaction_hour", hour(col("timestamp"))) \
            .withColumn("day_of_week", date_format(col("timestamp"), "EEEE")) \
            .withColumn("weekend_transaction", when(col("day_of_week").isin(["Saturday", "Sunday"]), True).otherwise(False)) \
            .withColumn("is_night_time", when((col("transaction_hour") >= 0) & (col("transaction_hour") <= 5), True).otherwise(False))
            
        return enriched_df
    
    def data_aggregate(self, df):
        customer_daily_window = Window.partitionBy("customer_id", "transaction_date")

        agg_df = df \
            .withColumn("daily_num_transactions", count("transaction_id").over(customer_daily_window)) \
            .withColumn("daily_total_amount", sum("amount_usd").over(customer_daily_window)) \
            .withColumn("daily_avg_amount", avg("amount_usd").over(customer_daily_window)) \
            .withColumn("daily_max_single_amount", max("amount_usd").over(customer_daily_window)) \
            .withColumn("daily_unique_countries", size(collect_set("country").over(customer_daily_window))) \
            .withColumn("daily_unique_merchants", size(collect_set("merchant").over(customer_daily_window))) \
            .withColumn("daily_unique_ips", size(collect_set("ip_address").over(customer_daily_window)))
            
        return agg_df
    
    def analysis_aggregate(self, df):
        country_summary = df.groupBy("transaction_date", "country").agg(
            sum(when(col("is_fraud") == False, 1).otherwise(0)).alias("legit_transactions"),
            sum(when(col("is_fraud") == True, 1).otherwise(0)).alias("fraud_transactions"),
            sum(when(col("is_fraud") == True, col("amount_usd")).otherwise(0)).alias("total_fraud_amount")
        ).coalesce(1)

        merchant_summary = df.groupBy("transaction_date", "merchant_category", "merchant_type", "high_risk_merchant").agg(
            sum(when(col("is_fraud") == False, 1).otherwise(0)).alias("legit"),
            sum(when(col("is_fraud") == True, 1).otherwise(0)).alias("fraud")
        ).coalesce(1)

        return country_summary, merchant_summary

