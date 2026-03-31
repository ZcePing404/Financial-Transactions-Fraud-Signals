# neo4j_writer.py
import logging
from storage.neo4j_repository import Neo4jRepository
from utils.neo4j_utils import Neo4jManager

logger = logging.getLogger(__name__)

_REQUIRED_COLUMNS = [
    "transaction_id",
    "customer_id",
    "card_number",
    "merchant",
    "amount",
    "amount_usd",
    "currency",
    "country",
    "timestamp",
    "is_fraud",
    "high_risk_merchant",
]

class Neo4jWriter:
    def __init__(self, uri: str, username: str, password: str):
        self._manager = Neo4jManager(uri, username, password)
        self._manager.verify_connectivity()
        self._manager.create_constraints()
        self._repo = Neo4jRepository(self._manager)

    def __call__(self, batch_df, batch_id: int):
        self.write_micro_batch(batch_df, batch_id)

    def write_micro_batch(self, batch_df, batch_id: int):
        try:
            available = [c for c in _REQUIRED_COLUMNS if c in batch_df.columns]
            slim_df = batch_df.select(*available)
    
            def process_partition(partition):
                rows = [row.asDict() for row in partition]
                if rows:
                    self._repo.write_batch(rows)
    
            slim_df.foreachPartition(process_partition)
    
            print(f"[Neo4j] batch {batch_id}: done!")
    
        except Exception as e:
            print(f"[Neo4j] batch {batch_id} FAILED: {e}")

    def close(self):
        self._manager.close()