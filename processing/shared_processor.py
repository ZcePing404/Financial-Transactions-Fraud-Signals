# Author: Isaac Kuan

from utils.spark_utils import SparkManager
from pyspark.sql.functions import from_json, date_format, to_date, hour, col, expr, when, broadcast, coalesce, lit

from utils.config.local_config import EXCHANGE_RATE_FILE

class SharedProcessor:

    @staticmethod
    def get_exchange_rate():
        rates_df = SparkManager().get_session().read \
            .option("multiLine", "true") \
            .json(EXCHANGE_RATE_FILE) \
            .cache()

        return broadcast(rates_df)
    
    @staticmethod
    def check_dataframe_validity(flattened_df):

        is_valid_rule = (
            col("transaction_id").isNotNull() &
            (col("transaction_id") != "") &
            col("customer_id").isNotNull() &
            (col("customer_id") != "") &
            col("timestamp").isNotNull() &
            col("amount").isNotNull() &
            (col("amount") > 0) &
            col("currency").isNotNull() &
            (col("currency") != "") &
            col("high_risk_merchant").isNotNull() &
            col("device_fingerprint").isNotNull() &
            (col("device_fingerprint") != "") &
            col("ip_address").isNotNull() &
            (col("ip_address") != "") &
            col("transaction_hour").isNotNull() &
            (col("is_fraud").isNotNull())
        )
        

        valid_df = flattened_df.filter(is_valid_rule)
        invalid_df = flattened_df.filter(~is_valid_rule)

        invalid_with_reason = invalid_df.withColumn("failure_reason", \
                             when(col("transaction_id").isNull(),"Missing Transaction ID") \
                            .when(col("transaction_id") == "", "Missing Transaction ID") \
                            .when(col("customer_id").isNull(), "Missing Customer ID") \
                            .when(col("timestamp").isNull(), "Missing timestamp") \
                            .when(col("amount").isNull() | (col("amount") <= 0), "Invalid Amount") \
                            .when(col("currency").isNull(), "Missing currency") \
                            .when(col("high_risk_merchant").isNull(), "MissingMerchant Risk Flag") \
                            .when(col("device_fingerprint").isNull(), "Missing device fingerprint") \
                            .when(col("ip_address").isNull(), "Missing IP address") \
                            .when(col("transaction_hour").isNull(), "Missing Transaction Hour") \
                            .when(col("is_fraud").isNull(), "Missing is fraud flag")
                        )

                                                    
        return valid_df, invalid_with_reason
  

    @staticmethod
    def transform_dataframe(valid_df, exchange_rate):
        removed_duplicates_df = valid_df \
                                .withWatermark("timestamp", "1 minute") \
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
            "distance_from_home": False,
            "weekend_transaction": False
        })

        convert_integer_to_boolean_df = filled_missing_values_df.withColumn(
            "distance_from_home",
            when(col("distance_from_home") == 1, True).otherwise(False)
        )
        
        enriched_df = convert_integer_to_boolean_df.join(
            exchange_rate,
            "currency", "left")

        final_df = enriched_df.withColumn("amount_usd", col("amount") * coalesce(col("exchange_rate"), lit(1.0)))

        
        return final_df.withColumn("last_processed_time", expr("current_timestamp()"))
    
    @staticmethod
    def data_enrich(df):
        enriched_df = df \
            .withColumn("transaction_date", to_date(col("timestamp"))) \
            .withColumn("transaction_hour", hour(col("timestamp"))) \
            .withColumn("day_of_week", date_format(col("timestamp"), "EEEE")) \
            .withColumn("weekend_transaction", when(col("day_of_week").isin(["Saturday", "Sunday"]), True).otherwise(False)) \
            .withColumn("is_night_time", when((col("transaction_hour") >= 0) & (col("transaction_hour") <= 5), True).otherwise(False))
            
        return enriched_df

    @staticmethod
    def parse_and_flatten(df, full_schema, velocity_schema):
        parsed_json_df = df.withColumn("values_json", from_json(col("value"), full_schema)).selectExpr("values_json.*")
        
        parsed_df = parsed_json_df.withColumn(
            "velocity_struct", 
            from_json(col("velocity_last_hour"), velocity_schema)
        )
        
        flattened_df = (
            parsed_df.drop("velocity_last_hour")
            .withColumn("hour_num_transactions", col("velocity_struct.num_transactions"))
            .withColumn("hour_total_amount", col("velocity_struct.total_amount"))
            .withColumn("hour_unique_merchants", col("velocity_struct.unique_merchants"))
            .withColumn("hour_unique_countries", col("velocity_struct.unique_countries"))
            .withColumn("hour_max_single_amount", col("velocity_struct.max_single_amount"))
            .drop("velocity_struct")
        )

        return flattened_df
