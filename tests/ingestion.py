from ingestion.transaction_dataset_loader import TransactionDatasetLoader
import os

dataset_handle = "ismetsemedov/transactions"
input_filename = "synthetic_fraud_data.csv"
output_directory = "ingestion/dataset"
hdfs_directory = "ingestion"
chunk_size = 100000

class IngestionTest:
    def __init__(self):
        if not os.path.exists(output_directory):
            os.makedirs(output_directory)
            
        self.dataset_loader = TransactionDatasetLoader(
            dataset_handle, 
            input_filename, 
            output_directory, 
            hdfs_directory,
            chunk_size
        )
    
    def setup(self):
        print("Downloading dataset...")
        csv_path = self.dataset_loader.load_dataset()
        print(f"File found at: {csv_path}")
        
        print("Converting CSV to JSON and splitting demo data...")
        total_processed = self.dataset_loader.save_file(csv_path, output_directory)
        print(f"Total processed: {total_processed}")
        print("JSON files successfully created in ingestion/dataset.")

        print(f"Finished.")
        self.dataset_loader.save_to_hdfs(output_directory)