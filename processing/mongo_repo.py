from utils.mongodb_utils import mongo_manager
from pymongo import MongoClient

class MongoRepository:
    def __init__(self, collection_name="fraud_analysis"):
            self.collection_name = collection_name
            self.options = mongo_manager.get_spark_options(self.collection_name)
            
            self.uri = self.options.get("connection.uri")
            
            if not self.uri:
                print("WARNING: URI not found in options. Using fallback Atlas string.")
                self.uri = "mongodb+srv://dbUser:abcd1234@cluster0.7vda6nt.mongodb.net/?appName=Cluster0"
            
            self.database_name = "FTFS"
            
            # 3. Finally, establish the connection
            try:
                self.client = MongoClient(
                    self.uri, 
                    serverSelectionTimeoutMS=5000
                )
                self.db = self.client[self.database_name]
                self.collection = self.db[self.collection_name]
                # Test connection immediately
                self.client.admin.command('ping') 
            except Exception as e:
                print(f"DATABASE CONNECTION ERROR: {e}")
        
    def write_stream(self,df,checkpoint_path):
        print(f"DEBUG: Write to mongo with options : {self.options}")
        return (
            df.writeStream
            .format("mongodb")
            .queryName(f"write_to_{self.collection_name}")
            .option("checkpointLocation", checkpoint_path)
            .options(**self.options)
            .outputMode("append")
            .start()
        )
        
    def get_country_spending_report(self):
        pipeline = [
            {"$group": {
                "_id": "$country", 
                "total_spent": {"$sum": "$amount_usd"}, 
                "avg_tx": {"$avg": "$amount_usd"}
            }},
            {"$sort": {"total_spent": -1}}
        ]
        return list(self.collection.aggregate(pipeline))

    def get_category_risk_report(self):
        pipeline = [
            {"$group": {"_id": "$merchant_category", "tx_count": {"$sum": 1}}},
            {"$sort": {"tx_count": -1}}
        ]
        return list(self.collection.aggregate(pipeline))


    def get_merchant_volume_report(self):
        pipeline = [
            {"$group": {
                "_id": "$merchant", 
                "total_volume": {"$sum": "$amount_usd"},
                "transaction_count": {"$sum": 1}
            }},
            {"$sort": {"total_volume": -1}},
            {"$limit": 10} # Keeps the report readable
        ]
        return list(self.collection.aggregate(pipeline))

    def get_fraud_by_country(self):
        pipeline = [
            {"$match": {"is_fraud": True}},
            {"$group": {
                "_id": "$country", 
                "fraud_count": {"$sum": 1},
                "total_fraud_loss": {"$sum": "$amount_usd"}
            }},
            {"$sort": {"fraud_count": -1}}
        ]
        return list(self.collection.aggregate(pipeline))

    def close_connection(self):
            self.client.close()