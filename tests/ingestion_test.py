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


# import kagglehub
# import pandas as pd
# import os
# import json
# from tqdm import tqdm

# dataset_handle = "ismetsemedov/transactions"
# filename = "synthetic_fraud_data.csv"
# chunk_size = 100000


# print("Downloading dataset...")
# path = kagglehub.dataset_download(dataset_handle)
# csv_path = os.path.join(path, filename)

# if not os.path.exists(csv_path):
#     raise FileNotFoundError("Dataset downloaded but file not found.")

# print(f"File found at: {csv_path}")

# project_root = os.path.dirname(os.path.abspath(__file__))
# output_dir = os.path.join(project_root, "ingestion")
# os.makedirs(output_dir, exist_ok=True)

# output_file = os.path.join(output_dir, "transactions.json")

# print(f"Output will be saved to: {output_file}")

# print("Converting CSV to JSON in chunks...")

# total_rows = 0

# with open(output_file, "w") as f:
#     for chunk in pd.read_csv(csv_path, chunksize=chunk_size):
#         chunk = chunk.dropna()

#         records = chunk.to_dict(orient="records")

#         for record in tqdm(records, desc="Processing chunk"):
#             f.write(json.dumps(record) + "\n")

#         total_rows += len(records)
#         print(f"Processed so far: {total_rows} rows")

# print(f"\nFinished. Total processed rows: {total_rows}")
# print("JSON file successfully created.")