# neo4j_repository.py
import logging
from utils.neo4j_utils import Neo4jManager

logger = logging.getLogger(__name__)

_UPSERT_TRANSACTION_CYPHER = """
MERGE (c:Customer  {customer_id:   $customer_id})
MERGE (cd:Card     {card_number:   $card_number})
MERGE (m:Merchant  {merchant_name: $merchant})
MERGE (co:Country  {country_code:  $country})
MERGE (t:Transaction {transaction_id: $transaction_id})
ON CREATE SET
    t.amount             = $amount,
    t.amount_usd         = $amount_usd,
    t.currency           = $currency,
    t.timestamp          = $timestamp,
    t.is_fraud           = $is_fraud,
    t.high_risk_merchant = $high_risk_merchant,
    t.ingested_at        = datetime()
MERGE (c)-[:OWNS]->(cd)
MERGE (cd)-[:MADE]->(t)
MERGE (t)-[:AT]->(m)
MERGE (t)-[:IN]->(co)
MERGE (m)-[:LOCATED_IN]->(co)
WITH t, c
WHERE t.is_fraud = true
MERGE (c)-[:FLAGGED_FOR_FRAUD]->(t)
"""

class Neo4jRepository:
    def __init__(self, neo4j_manager: Neo4jManager):
        self._driver = neo4j_manager.get_driver()

    def write_batch(self, rows: list[dict]):
        if not rows:
            return
        with self._driver.session(database="84d82a39") as session:
            session.execute_write(self._upsert_rows, rows)
        logger.debug(f"[Neo4j] wrote {len(rows)} transactions.")

    @staticmethod
    def _upsert_rows(tx, rows: list[dict]):
        for row in rows:
            tx.run(_UPSERT_TRANSACTION_CYPHER, **row)