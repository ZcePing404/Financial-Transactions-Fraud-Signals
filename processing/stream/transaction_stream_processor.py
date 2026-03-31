from pyspark.sql.functions import from_json, current_timestamp, col, expr, when, broadcast, coalesce, lit
from processing.transaction_schema import TransactionSchema
from processing.shared_processor import SharedProcessor
from utils.mongodb_utils import mongo_manager

# from processing.shared_processor import exchange_rates_df

class TransactionStreamProcessor:
    def __init__(self, spark_session, kafka_bootstrap_servers):
        self.spark = spark_session
        self.kafka_servers = kafka_bootstrap_servers
        self.full_schema = TransactionSchema.get_full_schema()
        self.velocity_schema = TransactionSchema.get_vel_schema()
        self.exchange_rates = SharedProcessor.get_exchange_rate()

    def read_from_kafka(self, topics):
        return self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.kafka_servers) \
            .option("subscribe", topics) \
            .option("startingOffsets", "latest") \
            .load()

    def parse_and_flatten_stream_dataframe(self, kafka_df):
        string_df = kafka_df.withColumn("value", expr("cast(value as string)"))
        return SharedProcessor.parse_and_flatten(string_df, self.full_schema, self.velocity_schema)
 
    def shrink_df_for_display(self, transformed_df):
        columns_to_display = ["transaction_id", "customer_id", "card_number", "merchant", "amount", "currency", "country", "high_risk_merchant", "is_fraud"]
        return transformed_df.select(*columns_to_display)

    def write_to_hadoop(self, save_format, df, output_path, checkpoint_path):
        return df.writeStream \
            .format(save_format) \
            .option("path", output_path) \
            .option("ignoreNullFields", "false") \
            .option("checkpointLocation", checkpoint_path) \
            .outputMode("append") \
            .start()


    def display_to_screen(self, df, checkpoint_path):
        return df.writeStream \
        .format("console") \
        .outputMode("append") \
        .option("checkpointLocation", checkpoint_path) \
        .trigger(processingTime='10 seconds') \
        .start()

