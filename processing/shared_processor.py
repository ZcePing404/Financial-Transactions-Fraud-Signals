from utils.spark_utils import SparkManager
from pyspark.sql.functions import from_json, current_timestamp, col, expr, when, broadcast, coalesce, lit

class SharedProcessor:

    @staticmethod
    def get_exchange_rate():
        rates_df = SparkManager().get_session().read \
            .option("multiLine", "true") \
            .json("file:///home/student/Financial-Transactions-Fraud-Signals/processing/exchangeRates.json") \
            .cache()

        return broadcast(rates_df)
    
    @staticmethod
    def check_dataframe_validity(flattened_df):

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
  

    @staticmethod
    def transform_dataframe(valid_df, exchange_rates):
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
            exchange_rates,
            convert_integer_to_boolean_df.currency == exchange_rates.currency_code, "left")

        final_df = enriched_df.withColumn("amount_usd", col("amount") * coalesce(col("exchange_rate"), lit(1.0)))

        
        return final_df.withColumn("last_processed_time", expr("current_timestamp()"))