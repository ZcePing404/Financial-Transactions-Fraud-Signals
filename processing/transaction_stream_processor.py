from pyspark.sql.functions import from_json, current_timestamp, col, expr, when, broadcast, coalesce, lit
from processing.transaction_schema import TransactionSchema

class TransactionStreamProcessor:
    def __init__(self, exchange_rates_df, spark_session, kafka_bootstrap_servers):
        self.spark = spark_session
        self.kafka_servers = kafka_bootstrap_servers
        self.full_schema = TransactionSchema.get_full_schema()
        self.velocity_schema = TransactionSchema.get_vel_schema()
        self.exchange_rates = broadcast(exchange_rates_df)

    def read_from_kafka(self, topics):
        return self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.kafka_servers) \
            .option("subscribe", topics) \
            .option("startingOffsets", "latest") \
            .load()

    def parse_and_flatten_stream_dataframe(self, kafka_df):
        
        parsed_json_df = kafka_df.withColumn("value", expr("cast(value as string)"))
        parsed_json_df = parsed_json_df.withColumn("values_json", from_json(col("value"), self.full_schema)).selectExpr("values_json.*")
        parsed_json_df = parsed_json_df.withColumn("velocity_struct", from_json(col("velocity_last_hour"), self.velocity_schema))
        
        flattened_df = (
            parsed_json_df.drop("velocity_last_hour")
            .withColumn("num_transactions", col("velocity_struct.num_transactions"))
            .withColumn("total_amount", col("velocity_struct.total_amount"))
            .withColumn("unique_merchants", col("velocity_struct.unique_merchants"))
            .withColumn("unique_countries", col("velocity_struct.unique_countries"))
            .withColumn("max_single_amount", col("velocity_struct.max_single_amount"))
            .drop("velocity_struct")
        )

        return flattened_df
    
    def parse_and_flatten_batch_dataframe(self, json_file_path):
        
        raw_df = self.spark.read.json(json_file_path)
        parsed_df = raw_df.withColumn(
                    "velocity_struct", 
                    from_json(col("velocity_last_hour"), self.velocity_schema)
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


    def check_dataframe_validity(self, flattened_df):

        is_valid_rule = (
            col("transaction_id").isNotNull() &
            col("customer_id").isNotNull() &
            col("timestamp").isNotNull() &
            col("amount").isNotNull() &
            (col("amount") > 0) &
            (col("currency").isNotNull()) &
            col("high_risk_merchant").isNotNull() &
            col("device_fingerprint").isNotNull() &
            col("ip_address").isNotNull() &
            col("transaction_hour").isNotNull() &
            (col("is_fraud").isNotNull())
        )

        valid_df = flattened_df.filter(is_valid_rule)
        invalid_df = flattened_df.filter(~is_valid_rule)

        invalid_with_reason = invalid_df.withColumn("failure_reason", \
                            when(col("transaction_id").isNull(),"Missing Transaction ID") \
                            .when(col("customer_id").isNull(), "Missing Customer ID") \
                            .when(col("timestamp").isNull(), "Missing timestamp") \
                            .when((col("amount").isNull()) | (col("amount") <= 0), "Invalid Amount") \
                            .when(col("currency").isNull(), "Missing currency") \
                            .when(col("high_risk_merchant").isNull(), "MissingMerchant Risk Flag") \
                            .when(col("device_fingerprint").isNull(), "Missing device fingerprint") \
                            .when(col("ip_address").isNull(), "Missing IP address") \
                            .when(col("transaction_hour").isNull(), "Missing Transaction Hour") \
                            .when(col("is_fraud").isNull(), "Missing is fraud flag")
                        )

                                                    
        return valid_df, invalid_with_reason

    
    def transform_dataframe(self, valid_df):
        valid_df_with_time = valid_df.withColumn("ingestion_time", current_timestamp())

        removed_duplicates_df = valid_df_with_time \
                                .withWatermark("ingestion_time", "30 seconds") \
                                .dropDuplicates(["transaction_id"])

        filled_missing_values_df = removed_duplicates_df.fillna({
            "merchant_category": "DEFAULT",
            "merchant_type": "DEFAULT",
            "merchant": "UNKNOWN",
            "city": "UNKNOWN",
            "city_size": "MEDIUM",
            "card_type": "UNKNOWN",
            "card_present": False,
            "device": "UNKNOWN",
            "channel": "UNKNOWN",
            "distance_from_home": 0,
            "weekend_transaction": False
        })

        convert_integer_to_boolean_df = filled_missing_values_df.withColumn(
            "is_distance_from_home",
            when(col("distance_from_home") == 1, True).otherwise(False)
        )
        
        enriched_df = convert_integer_to_boolean_df.join(
            self.exchange_rates,
            convert_integer_to_boolean_df.currency == self.exchange_rates.currency_code, "left")

        final_df = enriched_df.withColumn("amount_usd", col("amount") * coalesce(col("exchange_rate"), lit(1.0)))

        
        return final_df.withColumn("processed_at", expr("current_timestamp()"))

    def write_to_hadoop(self, save_format, df, output_path, checkpoint_path):
        return df.writeStream \
            .format(save_format) \
            .option("path", output_path) \
            .option("checkpointLocation", checkpoint_path) \
            .outputMode("append") \
            .start()

    def display_to_screen(self, df, checkpoint_path):
        return df.writeStream \
        .format("console") \
        .outputMode("complete") \
        .option("checkpointLocation", checkpoint_path) \
        .trigger(processingTime='10 seconds') \
        .start()

