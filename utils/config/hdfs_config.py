from hdfs_utils import hdfs_manager

HDFS_WEB_URL = "http://localhost:9870"
HDFS_BASE_URL = "hdfs://localhost:9000/user/"
HDFS_USER = "student"

INGESTION_PATH = hdfs_manager.get_hdfs_url("ingestion")
INGESTION_DEMO_PATH = hdfs_manager.get_hdfs_url("ingestion/dataset/transactions.json")

CURATED_TRANSACTION_PATH = hdfs_manager.get_hdfs_url("curated/transactions")
CURATED_INVALID_PATH = hdfs_manager.get_hdfs_url("curated/invalid_transactions")
CURATED_CHECKPOINT_PATH = hdfs_manager.get_hdfs_url("checkpoints/curated/streaming_job")
CURATED_INVALID_CHECKPOINT = hdfs_manager.get_hdfs_url("checkpoints/curated/invalid_transactions")
DISPLAY_CHECKPOINT = hdfs_manager.get_hdfs_url("checkpoints/curated/display_job")

PROCESSED_TRANSACTION_PATH = hdfs_manager.get_hdfs_url("processed/transactions")
PROCESSED_COUNTRY_PATH = hdfs_manager.get_hdfs_url("processed/country_summary")
PROCESSED_MERCHANT_PATH = hdfs_manager.get_hdfs_url("processed/merchant_summary")
PROCESSED_CHECKPOINT_PATH = hdfs_manager.get_hdfs_url("checkpoints/processed")

MONGO_CHECKPOINT = hdfs_manager.get_hdfs_url("checkpoints/curated/mongo_atlas")
NEO4J_CHECKPOINT = hdfs_manager.get_hdfs_url("checkpoints/curated/neo4j_job")