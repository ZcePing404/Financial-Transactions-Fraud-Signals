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
        
    def get_filtered_country_spending_report(self):
        pipeline = []

        if country:
            pipeline.append({"$match" : {country}})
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


    def get_vip_customer_report(self, limit_n = 10 , min_spend = 0):
        pipeline = [
            {
                "$group" : {
                    "_id" : "$customer_id",
                    "total_spent" : {"$sum" : "$amount_usd"},
                    "transaction_count" :   {"$sum" : 1},
                    "avg_transaction" : {"$avg" : "$amount_usd"},
                    "last_transaction" : {"$max" : "$timestamp"}
                }
            },

            {"$match" : {"total_spent" : {"$gte" : min_spend}}},
            {"$sort" : {"total_spent" : -1}},
            {"limit" : limit_n}
        ]
        return list(self.collection.aggregate(pipeline))
    # def get_category_risk_report(self):
    #     pipeline = [
    #         {"$group": {"_id": "$merchant_category", "tx_count": {"$sum": 1}}},
    #         {"$sort": {"tx_count": -1}}
    #     ]
    #     return list(self.collection.aggregate(pipeline))


    # def get_merchant_volume_report(self):
    #     pipeline = [
    #         {"$group": {
    #             "_id": "$merchant", 
    #             "total_volume": {"$sum": "$amount_usd"},
    #             "transaction_count": {"$sum": 1}
    #         }},
    #         {"$sort": {"total_volume": -1}},
    #         {"$limit": 10}
    #     ]
    #     return list(self.collection.aggregate(pipeline))

    # def get_fraud_by_country(self):
    #     pipeline = [
    #         {"$match": {"is_fraud": True}},
    #         {"$group": {
    #             "_id": "$country", 
    #             "fraud_count": {"$sum": 1},
    #             "total_fraud_loss": {"$sum": "$amount_usd"}
    #         }},
    #         {"$sort": {"fraud_count": -1}}
    #     ]
    #     return list(self.collection.aggregate(pipeline))

