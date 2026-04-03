from pymongo import MongoClient
from utils.config.mongdb_config import *

class MongoDBRepository:
    def __init__(self, mongo_uri=MONGODB_URI, db_name=MONGODB_DATABASE, collection_name=MONGODB_COLLECTION):
            self.collection_name = collection_name
            self.options = {
                "spark.mongodb.connection.uri": mongo_uri,
                "spark.mongodb.database": db_name,
                "spark.mongodb.collection": collection_name,
                "ssl": "true",              
                "ssl.allowInsecure": "true" 
            }
            
            self.uri = self.options.get("connection.uri")
            
            if not self.uri:
                self.uri = MONGODB_URI
            
            self.database_name = db_name
            
            try:
                self.client = MongoClient(
                    self.uri, 
                    serverSelectionTimeoutMS=5000
                )
                self.db = self.client[self.database_name]
                self.collection = self.db[self.collection_name]

                self.client.admin.command('ping') 
            except Exception as e:
                print(f"DATABASE CONNECTION ERROR: {e}")
        
    def write_stream(self, df, checkpoint_path):
        selected_df = df.select(
            "transaction_id",
            "customer_id",
            "timestamp",
            "merchant_category",
            "amount_usd",
            "is_fraud",
            "merchant",
            "country"
        )

        return (
            selected_df.writeStream
            .format("mongodb")
            .queryName(f"write_to_{self.collection_name}")
            .option("checkpointLocation", checkpoint_path)
            .options(**self.options)
            .outputMode("append")
            .start()
        )
        
    def get_filtered_country_spending_report(self, country = None, min_total = 0):
        pipeline = []

        if country:
            pipeline.append({"$match" : {"country": country}})
        pipeline.append({
            "$group" : {
                "_id" : "$country",
                "total_spent" : {"$sum": "$amount_usd"},
                "avg_tx" : {"$avg"  : "$amount_usd"}
            }
        })

        if min_total > 0:
            pipeline.append({"$match" : {"total_spent" : {"$gte" : min_total}}})
        
        pipeline.append({"$sort": {"total_spent": -1}})
        return list(self.collection.aggregate(pipeline))

    def get_high_risk_customer_report(self, limit_n=10):
        pipeline = [
            {
                "$group": {
                    "_id": "$customer_id",
                    "total_volume": {"$sum": "$amount_usd"},
                    "fraud_loss": {
                        "$sum": {"$cond": [{"$eq": ["$is_fraud", True]}, "$amount_usd", 0]}
                    },
                    "fraud_events": {
                        "$sum": {"$cond": [{"$eq": ["$is_fraud", True]}, 1, 0]}
                    }
                }
            },
            {
                "$project": {
                    "total_volume": 1,
                    "fraud_loss": 1,
                    "fraud_events": 1,
                    "risk_score": {
                        "$cond": [
                            {"$gt": ["$total_volume", 0]},
                            {"$multiply": [{"$divide": ["$fraud_loss", "$total_volume"]}, 100]},
                            0
                        ]
                    }
                }
            },
            {"$sort": {"risk_score": -1, "fraud_loss": -1}},
            {"$limit": limit_n}
        ]
        return list(self.collection.aggregate(pipeline))


