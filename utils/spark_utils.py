from pyspark.sql import SparkSession

class SparkManager:
    def __init__(self, app_name="Financial Transaction Fraud Signal Stream Processing"):
        self.spark = SparkSession.builder \
        .appName("Financial Transaction Fraud -- Streaming from Kafka") \
        .config("spark.streaming.stopGracefullyOnShutdown", True) \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:3.5.5") \
        .config("spark.sql.shuffle.partitions", 4) \
        .master("local[*]")\
        .getOrCreate()

    def get_session(self):
        return self.spark