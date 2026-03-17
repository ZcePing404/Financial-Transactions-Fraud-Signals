from utils.hdfs_utils import hdfs_manager

class TransactionBatchProcessor:
    def __init__(self, spark_session):
        self.spark = spark_session
        self.curated_dir = hdfs_manager.get_hdfs_url("curated")
        self.processed_dir = hdfs_manager.get_hdfs_url("processed")

    def load_curated_data(self, dataset_name):
        path = f"{self.curated_dir}/{dataset_name}.parquet"
        print(f"Loading data from: {path}")
        return self.spark.read.parquet(path)
    
    def save_processed_data(self, df, output_folder):
        output_path = f"{self.processed_dir}/{output_folder}"
        print(f"Saving processed data to: {output_path}")
        
        df.write \
            .mode("overwrite") \
            .parquet(output_path)