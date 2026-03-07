import json
import time
from kafka import KafkaProducer

class TransactionProducer:
    def __init__(self, bootstrap_servers, topic_name, file_path, delay_seconds):
        self.bootstrap_servers = bootstrap_servers
        self.topic_name = topic_name
        self.file_path = file_path
        self.delay_seconds = delay_seconds
        self.producer = self._create_producer()
        self.sent_count = 0

    def _create_producer(self):
        return KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks=1,
            retries=3
        )

    def start_streaming(self):
        with open(self.file_path) as f:
            for line in f:
                self.producer.send(self.topic_name, json.loads(line))
                self.sent_count += 1
                
                if self.sent_count % 100 == 0:
                        print(f"Sent: {self.sent_count} records...")
                time.sleep(self.delay_seconds)

        self.producer.flush()
        print("Finished simulation stramining data.")