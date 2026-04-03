# Author: Isaac Kuan

from pyspark.sql.functions import col, expr, when, to_date, hour, date_format, lit
from processing.transaction_schema import TransactionSchema
from processing.shared_processor import SharedProcessor

class TransactionStreamProcessor:
    def __init__(self, spark_session, curated_path, invalid_path, kafka_bootstrap_servers):
        self.spark = spark_session
        self.curated_path = curated_path
        self.invalid_path = invalid_path
        self.kafka_servers = kafka_bootstrap_servers
        self.full_schema = TransactionSchema.get_full_schema()
        self.velocity_schema = TransactionSchema.get_vel_schema()
        self.exchange_rates = SharedProcessor.get_exchange_rate()

    def read_from_kafka(self, topics):
        return self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.kafka_servers) \
            .option("subscribe", topics) \
            .option("maxOffsetsPerTrigger", 10000) \
            .option("startingOffsets", "earliest") \
            .load()

    def parse_and_flatten_stream_dataframe(self, kafka_df):
        string_df = kafka_df.withColumn("value", expr("cast(value as string)"))
        return SharedProcessor.parse_and_flatten(string_df, self.full_schema, self.velocity_schema)

    def data_enrich(self, transformed_df):
        enriched_df = transformed_df \
            .withColumn("transaction_date", to_date(col("timestamp"))) \
            .withColumn("transaction_hour", hour(col("timestamp"))) \
            .withColumn("day_of_week", date_format(col("timestamp"), "EEEE")) \
            .withColumn("weekend_transaction", when(col("day_of_week").isin(["Saturday", "Sunday"]), True).otherwise(False)) \
            .withColumn("is_night_time", when((col("transaction_hour") >= 0) & (col("transaction_hour") <= 5), True).otherwise(False))
        return enriched_df


    def shrink_df_for_display(self, transformed_df):
        columns_to_display = ["transaction_id", "customer_id", "card_number", "merchant", "amount", "currency", "country", "high_risk_merchant", "is_fraud", "amount_usd"]
        fraud_records = transformed_df.filter(transformed_df.is_fraud == True)
        return fraud_records.select(*columns_to_display)

    def process_and_write(self, batch_df, batch_id):
        
        batch_df.persist()

        try:
            valid_df, invalid_df = SharedProcessor.check_dataframe_validity(batch_df)
            transformed_df = SharedProcessor.transform_dataframe(valid_df, self.exchange_rates)
            final_df = self.data_enrich(transformed_df)
            final_df = final_df.withColumn("is_historical", lit(False))
            
            final_df.write \
                .format("parquet") \
                .mode("append") \
                .save(self.curated_path)

            invalid_df.write \
                .format("json") \
                .mode("append") \
                .save(self.invalid_path)

            print("Displaying Fraud records")
            print(f"Batch ID: {batch_id}")
            display_df = self.shrink_df_for_display(final_df)
            display_df.show(n=20, truncate=False)

            print(f"Total records in this batch: {batch_df.count()}")

        except Exception as e:
            print(f"Error processinng batch {batch_id} : {e}")
            raise e
                
        finally:
            batch_df.unpersist()