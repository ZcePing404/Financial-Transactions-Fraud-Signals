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
        return os.path.join(os.getcwd(), self.output_directory, self.output_filename)

    def save_file(self, csv_path, output_file, demo_file, records_to_extract=10000):
        total_processed = 0
        demo_count = 0
        
        # Read the file in chunks
        chunks = pd.read_csv(csv_path, chunksize=self.chunk_size)
        
        # Wrap the chunk iterator with tqdm to create the progress bar
        with open(output_file, "w") as full_file, open(demo_file, "w") as demo_file_handler:
            for chunk in tqdm(chunks, desc="Processing CSV chunks", unit="chunk"):
                clean_chunk = chunk.dropna()
                records = clean_chunk.to_dict(orient="records")
                
                for record in records:
                    json_record = json.dumps(record) + "\n"
                    
                    if demo_count < records_to_extract:
                        demo_file_handler.write(json_record)
                        demo_count += 1
                    else:
                        full_file.write(json_record)
                    
                    total_processed += 1
                
        return total_processed