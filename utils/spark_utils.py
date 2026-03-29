from pyspark.sql import SparkSession

class SparkManager:
    def __init__(self, app_name="Financial Transaction Fraud", job_type="stream"):    

        kafka_package = "org.apache.spark:spark-sql-kafka-0-10_2.13:3.5.5"
        mongo_package = "org.mongodb.spark:mongo-spark-connector_2.13:10.3.0"
        builder = SparkSession.builder \
            .appName(app_name) \
            .config("spark.jars.packages", f"{kafka_package},{mongo_package}") \
            .config("spark.sql.shuffle.partitions", 4) \
            .master("local[*]")
            
        if job_type == "stream":
            builder = builder \
                .config("spark.streaming.stopGracefullyOnShutdown", True) \

        self.spark = builder.getOrCreate()
        self.spark.sparkContext.setLogLevel("ERROR")

    def get_session(self):
        return self.spark