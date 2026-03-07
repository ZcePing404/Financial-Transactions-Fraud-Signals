import json
import time
from kafka import KafkaProducer

class TransactionProducer:
    def __init__(self, bootstrap_servers, topic_name, file_path, delay_seconds=0.2):
        self.bootstrap_servers = bootstrap_servers
        self.topic_name = topic_name
        self.file_path = file_path
        self.delay_seconds = delay_seconds
        self.producer = self._create_producer()

    def _create_producer(self):
        return KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks='all',
            retries=3
        )

    def start_streaming(self):
        with open(self.file_path) as f:
            for line in f:
                self.producer.send(self.topic_name, json.loads(line))
                print(f"Sent: {line.strip()}")
                time.sleep(self.delay_seconds)

        self.producer.flush()
        print("Finished simulation stramining data.")