import json
import time
from kafka import KafkaProducer

class TransactionProducer:
    def __init__(self, bootstrap_servers, file_path, delay_seconds):
        self.bootstrap_servers = bootstrap_servers
        self.file_path = file_path
        self.delay_seconds = delay_seconds
        self.producer = self._create_producer()
        self.sent_count = 0
        self.topics = {
                "usa": "usa-transactions",
                "singapore": "singapore-transactions",
                "legit": "legit-transactions",
                "fraud": "fraud-transactions"
        }

    def _create_producer(self):
        return KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            acks=1,
            retries=3
        )

    def start_streaming(self):
        print("Starting routed streaming...")
        with open(self.file_path) as f:
            for line in f:
                transaction = json.loads(line)
                
                country = transaction.get("country", "").upper()
                if country == "USA":
                    self.producer.send(self.topics["usa"], transaction)
                elif country in ["SINGAPORE"]:
                    self.producer.send(self.topics["singapore"], transaction)

                is_fraud = transaction.get("is_fraud")
                if is_fraud == 1 or is_fraud is True:
                    self.producer.send(self.topics["fraud"], transaction)
                else:
                    self.producer.send(self.topics["legit"], transaction)
                self.sent_count += 1
                
                if self.sent_count % 100 == 0:
                        print(f"Sent: {self.sent_count} records...")
                time.sleep(self.delay_seconds)

        self.producer.flush()
        print("Finished streaming all routed data.s")