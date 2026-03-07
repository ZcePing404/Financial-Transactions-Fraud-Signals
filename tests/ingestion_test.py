from ingestion.transaction_dataset_loader import TransactionDatasetLoader


dataset_handle = "ismetsemedov/transactions"
input_filename = "synthetic_fraud_data.csv"
output_directory = "ingestion"
output_filename = "transactions.json"
chunk_size = 100000

class IngestionTest:
    def __init__(self):
        self.dataset_loader = TransactionDatasetLoader(
            dataset_handle, 
            input_filename, 
            output_directory, 
            output_filename, 
            chunk_size
        )
    
    def setup(self):
        print("Downloading dataset...")
        csv_path = self.dataset_loader.load_dataset()
        print(f"File found at: {csv_path}")

        output_path = self.dataset_loader.get_destination_filepath()
        print(f"Output will be saved to: {output_path}")

        print("Converting CSV to JSON in chunks...")
        total_processed = self.dataset_loader.save_file(csv_path, output_path)
        print(f"\nFinished. Total processed rows: {total_processed}")
        print("JSON file successfully created.")