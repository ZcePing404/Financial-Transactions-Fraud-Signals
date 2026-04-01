from ingestion.transaction_dataset_loader import TransactionDatasetLoader
import os
from utils.config.hdfs_config import *
from utils.config.local_config import *

chunk_size = 100000

class SetupStarter:
    def __init__(self):
        if not os.path.exists(DATASET_PATH):
            os.makedirs(DATASET_PATH)

        self.dataset_loader = TransactionDatasetLoader(
            dataset_handle=KAGGLE_PATH, 
            input_filename=KAGGLE_DATASET_FILE, 
            hdfs_directory=HDFS_INGESTION_PATH,
            chunk_size=chunk_size
        )
    
    def setup(self):
        print("Downloading dataset...")
        csv_path = self.dataset_loader.load_dataset()
        print(f"File found at: {csv_path}")
        
        print("Converting CSV to JSON and splitting demo data...")
        total_processed = self.dataset_loader.save_file(csv_path, DATASET_PATH)
        print(f"Total processed: {total_processed}")
        print("JSON files successfully created in ingestion/dataset.")

        print(f"Finished.")
        self.dataset_loader.save_to_hdfs(HDFS_INGESTION_PATH)