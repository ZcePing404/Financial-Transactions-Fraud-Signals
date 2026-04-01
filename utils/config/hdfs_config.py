HDFS_WEB_URL = "http://localhost:9870"
HDFS_BASE_URL = "hdfs://localhost:9000/user/"
HDFS_USER = "student"

INGESTION_PATH = f"{HDFS_BASE_URL}{HDFS_USER}/ingestion"
INGESTION_DEMO_PATH = f"{HDFS_BASE_URL}{HDFS_USER}/ingestion/dataset/transactions.json"

CURATED_TRANSACTION_PATH = f"{HDFS_BASE_URL}{HDFS_USER}/curated/transactions"
CURATED_INVALID_PATH = f"{HDFS_BASE_URL}{HDFS_USER}/curated/invalid_transactions"
CURATED_CHECKPOINT_PATH = f"{HDFS_BASE_URL}{HDFS_USER}/checkpoints/curated/streaming_job"
CURATED_INVALID_CHECKPOINT = f"{HDFS_BASE_URL}{HDFS_USER}/checkpoints/curated/invalid_transactions"
DISPLAY_CHECKPOINT = f"{HDFS_BASE_URL}{HDFS_USER}/checkpoints/curated/display_job"

PROCESSED_TRANSACTION_PATH = f"{HDFS_BASE_URL}{HDFS_USER}/processed/transactions"
PROCESSED_COUNTRY_PATH = f"{HDFS_BASE_URL}{HDFS_USER}/processed/country_summary"
PROCESSED_MERCHANT_PATH = f"{HDFS_BASE_URL}{HDFS_USER}/processed/merchant_summary"
PROCESSED_CHECKPOINT_PATH = f"{HDFS_BASE_URL}{HDFS_USER}/checkpoints/processed"

MONGO_CHECKPOINT = f"{HDFS_BASE_URL}{HDFS_USER}/checkpoints/curated/mongo_atlas"
NEO4J_CHECKPOINT = f"{HDFS_BASE_URL}{HDFS_USER}/checkpoints/curated/neo4j_job"