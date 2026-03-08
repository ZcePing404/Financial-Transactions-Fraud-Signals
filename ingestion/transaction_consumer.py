# Author: [Insert Your Name Here]
import json
from kafka import KafkaConsumer
from hdfs import InsecureClient

class TransactionConsumer:
    def __init__(self, bootstrap_servers, topic_name, hdfs_url, hdfs_user, hdfs_directory, hdfs_filename, batch_size=50000):
        self.hdfs_file_path = f"{hdfs_directory}/{hdfs_filename}"
        self.batch_size = batch_size
        self.hdfs_client = self._init_hdfs_client(hdfs_url, hdfs_user, hdfs_directory)
        self.consumer = self._init_kafka_consumer(topic_name, bootstrap_servers)
        self.total_records_saved = 0

    def _init_hdfs_client(self, hdfs_url, hdfs_user, hdfs_directory):
        client = InsecureClient(hdfs_url, user=hdfs_user)
        client.makedirs(hdfs_directory)
        return client

    def _init_kafka_consumer(self, topic_name, bootstrap_servers):
        return KafkaConsumer(
            topic_name,
            bootstrap_servers=bootstrap_servers,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )

    def _store_to_hdfs(self, buffer): 
        if not buffer:
            return
        num_records_in_batch = len(buffer)
        data_generator = (json_str + "\n" for json_str in buffer)
        
        try:
            if not self.hdfs_client.status(self.hdfs_file_path, strict=False):
                self.hdfs_client.write(self.hdfs_file_path, data_generator, encoding='utf-8')
                self.total_records_saved += num_records_in_batch
                print(f"Created file. Records in this batch: {num_records_in_batch} | Total saved: {self.total_records_saved}")
            else:
                self.hdfs_client.write(self.hdfs_file_path, data_generator, append=True, encoding='utf-8')
                self.total_records_saved += num_records_in_batch
            print(f"Appended records. Records in this batch: {num_records_in_batch} | Total saved: {self.total_records_saved}")
                
        except Exception as exception_details:
            print(f"Error writing to HDFS: {exception_details}")
        
        buffer.clear()

    def start_streaming(self):
        print("Consumer started...")
        buffer = []

        try:
            for message in self.consumer:
                transaction = message.value
                buffer.append(json.dumps(transaction))

                # If we hit the batch limit, store and clear
                if len(buffer) >= self.batch_size:
                    self._store_to_hdfs(buffer)
        except KeyboardInterrupt:
            print("Streaming stopped by user.")
        finally:
            if buffer:
                print(f"Flushing final leftover records: {len(buffer)}")
                self._store_to_hdfs(buffer)
            
            print(f"Streaming complete. Total records saved: {self.total_records_saved}")