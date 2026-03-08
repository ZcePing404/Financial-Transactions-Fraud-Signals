import os
import json
import kagglehub
import pandas as pd
from tqdm import tqdm

class TransactionDatasetLoader:
    def __init__(self, dataset_handle, input_filename, output_directory, output_filename, chunk_size):
        self.dataset_handle = dataset_handle
        self.input_filename = input_filename
        self.output_directory = output_directory
        self.output_filename = output_filename
        self.chunk_size = chunk_size

    def load_dataset(self):
        download_path = kagglehub.dataset_download(self.dataset_handle)
        csv_path = os.path.join(download_path, self.input_filename)
        
        if not os.path.exists(csv_path):
            raise FileNotFoundError("Dataset downloaded but file not found.")
        
        return csv_path

    def get_destination_filepath(self):
        return os.path.join(os.path.dirname(os.path.abspath(__file__)), self.output_filename)

    def save_file(self, csv_path, output_file):
        total_rows = 0
        
        with open(output_file, "w") as file_handler:
            for chunk in pd.read_csv(csv_path, chunksize=self.chunk_size):
                clean_chunk = chunk.dropna()

                filtered_chunk = clean_chunk[
                    (clean_chunk["country"] == "USA") &
                    (clean_chunk["currency"] == "USD")
                ]

                records = filtered_chunk.to_dict(orient="records")
                
                for record in tqdm(records, desc="Processing chunk"):
                    file_handler.write(json.dumps(record) + "\n")
                    
                total_rows += len(records)
                print(f"Processed so far: {total_rows} rows")
                
        return total_rows