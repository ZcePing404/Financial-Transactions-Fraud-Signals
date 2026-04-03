# Author: Chai Jing Yi

from neo4j import GraphDatabase
from pyspark.sql.functions import col
from utils.config.neo4j_config import *
from utils.spark_utils import SparkManager

class Neo4jRepository:
    def __init__(self, uri=NEO4J_URI, username=NEO4J_USER, password=NEO4J_PASSWORD):
        self.spark = SparkManager(job_type="stream").get_session()
        self.uri = uri
        self.username = username
        self.password = password
        
        self._driver = GraphDatabase.driver(uri, auth=(username, password))

    def get_driver(self):
        return self._driver

    def verify_connectivity(self):
        self._driver.verify_connectivity()

    def close(self):
        if self._driver:
            self._driver.close()

    def create_constraints(self):
        constraints = CONSTRAINTS
        with self._driver.session(database=NEO4J_DATABASE) as session:
            for cypher in constraints:
                session.run(cypher)

    def data_filter(self, df):
        filtered_df = df.filter(col("is_historical") == False)

        return filtered_df.select(
            "transaction_id",
            "customer_id",
            "card_number",
            "merchant",
            "amount",
            "amount_usd",
            "currency",
            "country",
            "timestamp",
            "is_fraud",
            "high_risk_merchant",
        )


    def write_to_database(self, spark, hdfs_curated_path, checkpoint_path):
        hdfs_stream_df = spark.readStream \
            .format("parquet") \
            .load(hdfs_curated_path)

        selected_df = self.data_filter(hdfs_stream_df)
        print(f"Initializing Neo4j write stream...")

        query = selected_df.writeStream \
            .format("org.neo4j.spark.DataSource") \
            .option("url", self.uri) \
            .option("authentication.type", "basic") \
            .option("authentication.basic.username", self.username) \
            .option("authentication.basic.password", self.password) \
            .option("query", UPSERT_TRANSACTION_CYPHER) \
            .option("checkpointLocation", checkpoint_path) \
            .option("batch.size", "1000") \
            .option("transaction.retries", "10") \
            .outputMode("append") \
            .start()
            
        return query

    def run_query(self, query, parameters=None):
        if parameters is None:
            parameters = {}
            
        try:
            with self._driver.session(database=NEO4J_DATABASE) as session:
                result = session.run(query, parameters)   

                return [record.data() for record in result]
                
        except Exception as e:
            return []