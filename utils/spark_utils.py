from pyspark.sql import SparkSession
from utils.config.spark_config import *

class SparkManager:
    def __init__(self, app_name="Financial Transaction Fraud", job_type="stream"):    

        builder = SparkSession.builder \
            .appName(app_name) \
            .config("spark.sql.shuffle.partitions", 4) \
            .master("local[*]")
            
        if job_type == "stream":
            builder = builder \
                .config("spark.jars.packages", f"{KAFKA_PACKAGE},{MONGO_PACKAGE},{NEO4J_PACKAGE}") \
                .config("spark.streaming.stopGracefullyOnShutdown", True) \
                .config("spark.sql.streaming.schemaInference", True)

        self.spark = builder.getOrCreate()
        self.spark.sparkContext.setLogLevel("ERROR")

    def get_session(self):
        return self.spark