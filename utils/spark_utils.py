from pyspark.sql import SparkSession

class SparkManager:
    def __init__(self, app_name="Financial Transaction Fraud", job_type="stream"):    

        kafka_package = "org.apache.spark:spark-sql-kafka-0-10_2.13:3.5.5"
        mongo_package = "org.mongodb.spark:mongo-spark-connector_2.13:10.3.0"
        neo4j_package = "org.neo4j:neo4j-connector-apache-spark_2.12:5.3.0_for_spark_3"
        
        builder = SparkSession.builder \
            .appName(app_name) \
            .config("spark.jars.packages", f"{kafka_package},{mongo_package},{neo4j_package}") \
            .config("spark.sql.shuffle.partitions", 4) \
            .master("local[*]")
            
        if job_type == "stream":
            builder = builder \
                .config("spark.streaming.stopGracefullyOnShutdown", True) \

        self.spark = builder.getOrCreate()
        self.spark.sparkContext.setLogLevel("ERROR")

    def get_session(self):
        return self.spark