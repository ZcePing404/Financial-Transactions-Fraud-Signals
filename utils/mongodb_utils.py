class MongoDBManager:
    def __init__(self):
        self.mongo_uri = "mongodb+srv://dbUser:abcd1234@cluster0.7vda6nt.mongodb.net/?appName=Cluster0"
        self.db_name = "FTFS"

    def get_spark_options(self, collection):
        return {
            "spark.mongodb.connection.uri": self.mongo_uri,
            "spark.mongodb.database": self.db_name,
            "spark.mongodb.collection": collection,
            "ssl": "true",              
            "ssl.allowInsecure": "true" 
        }

mongo_manager = MongoDBManager()