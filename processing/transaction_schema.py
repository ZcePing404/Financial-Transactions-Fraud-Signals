# Author: Isaac Kuan

from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, IntegerType, BooleanType

class TransactionSchema:
    @staticmethod
    def get_full_schema():
        return StructType([
            StructField("transaction_id", StringType(), False),
            StructField("customer_id", StringType(), False),
            StructField("card_number", StringType(), False), 
            StructField("timestamp", TimestampType(), False),
            StructField("merchant_category", StringType(), True),
            StructField("merchant_type", StringType(), True),
            StructField("merchant", StringType(), True),
            StructField("amount", DoubleType(), False),
            StructField("currency", StringType(), False),
            StructField("country", StringType(), True),
            StructField("city", StringType(), True),
            StructField("city_size", StringType(), True),
            StructField("card_type", StringType(), True),
            StructField("card_present", StringType(), True),
            StructField("device", StringType(), True),
            StructField("channel", StringType(), True),
            StructField("device_fingerprint", StringType(), False),
            StructField("ip_address", StringType(), False),
            StructField("distance_from_home", IntegerType(), True),
            StructField("high_risk_merchant", BooleanType(), False),
            StructField("transaction_hour", IntegerType(), False),
            StructField("weekend_transaction", BooleanType(), True),
            StructField("velocity_last_hour", StringType(), True),
            StructField("is_fraud", BooleanType(), False)
        ])

    @staticmethod
    def get_vel_schema():
        return StructType([
            StructField("num_transactions", IntegerType(), False),
            StructField("total_amount", DoubleType(), False),
            StructField("unique_merchants", IntegerType(), False),
            StructField("unique_countries", IntegerType(), False),
            StructField("max_single_amount", DoubleType(), False),
        ])
