import math
import os
import json
import kagglehub
import pandas as pd
from tqdm import tqdm
from utils.hdfs_utils import hdfs_manager

files_to_upload = [
    "transactions.json",
    "usa_data.json",
    "sg_data.json",
    "legit_data.json",
    "fraud_data.json"
]

class TransactionDatasetLoader:
    def __init__(self, dataset_handle, input_filename, output_directory, hdfs_directory, chunk_size):
        self.dataset_handle = dataset_handle
        self.input_filename = input_filename
        self.output_directory = output_directory
        self.hdfs_directory = hdfs_directory
        self.chunk_size = chunk_size

    def load_dataset(self):
        download_path = kagglehub.dataset_download(self.dataset_handle)
        csv_path = os.path.join(download_path, self.input_filename)
        
        if not os.path.exists(csv_path):
            raise FileNotFoundError("Dataset downloaded but file not found.")
        
        return csv_path

    def save_file(self, csv_path, output_dir, records_to_extract=10000):
        total_rows = sum(1 for _ in open(csv_path)) - 1
        total_chunks = math.ceil(total_rows / self.chunk_size)
        split_point = total_rows - records_to_extract
        current_row = 0

        for f in files_to_upload:
            if os.path.exists(f"{output_dir}/{f}"):
                os.remove(f"{output_dir}/{f}")

        chunks = pd.read_csv(csv_path, chunksize=self.chunk_size)

        for chunk in tqdm(chunks, desc="Processing Data", total=total_chunks, unit="chunk"):
            chunk_length = len(chunk)
            
            if current_row + chunk_length <= split_point:
                self._filter_file(chunk, output_dir)
                
            elif current_row < split_point and current_row + chunk_length > split_point:
                rows_for_rest = split_point - current_row
                
                rest_df = chunk.iloc[:rows_for_rest]
                latest_df = chunk.iloc[rows_for_rest:]
                
                self._filter_file(rest_df, output_dir)
                latest_df.to_json(f"{output_dir}/transactions.json", orient="records", lines=True, mode='a')
                
            else:
                chunk.to_json(f"{output_dir}/transactions.json", orient="records", lines=True, mode='a')
                
            current_row += chunk_length
        return total_rows

    
    def _filter_file(self, df, output_dir):
        usd_df = df[df['currency'] == 'USD']
        sg_df = df[df['currency'] == 'SGD']
        legit_df = df[df['is_fraud'].isin([False, 0, "0", "false", "False"])]
        fraud_df = df[df['is_fraud'].isin([True, 1, "1", "true", "True"])]
        
        if not usd_df.empty: usd_df.to_json(f"{output_dir}/{files_to_upload[1]}", orient="records", lines=True, mode='a')
        if not sg_df.empty: sg_df.to_json(f"{output_dir}/{files_to_upload[2]}", orient="records", lines=True, mode='a')
        if not legit_df.empty: legit_df.to_json(f"{output_dir}/{files_to_upload[3]}", orient="records", lines=True, mode='a')
        if not fraud_df.empty: fraud_df.to_json(f"{output_dir}/{files_to_upload[4]}", orient="records", lines=True, mode='a')


    def save_to_hdfs(self, output_dir):                
        try:
            client = hdfs_manager.get_or_create_client(self.hdfs_directory)
            
            for file_name in files_to_upload:
                local_path = f"{output_dir}/{file_name}"
                hdfs_destination = f"{self.hdfs_directory}/{file_name}"
                
                if os.path.exists(local_path):
                    print(f"Uploading {file_name}...")
                    client.upload(hdfs_destination, local_path, overwrite=True)
                    
            print("All files successfully stored in HDFS!")
            
        except Exception as e:
            print(f"Error writing to HDFS: {e}")

    # def save_file(self, csv_path, output_file, demo_file, records_to_extract=10000):
    #     total_processed = 0
    #     demo_count = 0
        
    #     chunks = pd.read_csv(csv_path, chunksize=self.chunk_size)
        
    #     with open(output_file, "w") as full_file, open(demo_file, "w") as demo_file_handler:
    #         for chunk in tqdm(chunks, desc="Processing CSV chunks", unit="chunk"):
    #             records = chunk.to_dict(orient="records")
                
    #             for record in records:
    #                 json_record = json.dumps(record) + "\n"
                    
    #                 if demo_count < records_to_extract:
    #                     demo_file_handler.write(json_record)
    #                     demo_count += 1
    #                 else:
    #                     full_file.write(json_record)
                    
    #                 total_processed += 1
                
    #     return total_processed