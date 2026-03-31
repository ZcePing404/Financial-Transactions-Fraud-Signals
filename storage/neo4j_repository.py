from neo4j import GraphDatabase

UPSERT_TRANSACTION_CYPHER = """
MERGE (c:Customer  {customer_id:   event.customer_id})
MERGE (cd:Card     {card_number:   event.card_number})
MERGE (m:Merchant  {merchant_name: event.merchant})
MERGE (co:Country  {country_code:  event.country})
MERGE (t:Transaction {transaction_id: event.transaction_id})
ON CREATE SET
    t.amount             = event.amount,
    t.amount_usd         = event.amount_usd,
    t.currency           = event.currency,
    t.timestamp          = event.timestamp,
    t.is_fraud           = event.is_fraud,
    t.high_risk_merchant = event.high_risk_merchant,
    t.ingested_at        = datetime()
MERGE (c)-[:OWNS]->(cd)
MERGE (cd)-[:MADE]->(t)
MERGE (t)-[:AT]->(m)
MERGE (t)-[:IN]->(co)
MERGE (m)-[:LOCATED_IN]->(co)
WITH t, c, event
WHERE event.is_fraud = true
MERGE (c)-[:FLAGGED_FOR_FRAUD]->(t)
"""

class Neo4jRepository:
    def __init__(self, uri: str, username: str, password: str):
        self.uri = uri
        self.username = username
        self.password = password
        
        self._driver = GraphDatabase.driver(uri, auth=(username, password))

    def get_driver(self):
        return self._driver

    def verify_connectivity(self):
        self._driver.verify_connectivity()

    def close(self):
        if self._driver:
            self._driver.close()

    def create_constraints(self):
        constraints = [
            "CREATE CONSTRAINT IF NOT EXISTS FOR (t:Transaction)  REQUIRE t.transaction_id IS UNIQUE",
            "CREATE CONSTRAINT IF NOT EXISTS FOR (c:Customer)     REQUIRE c.customer_id    IS UNIQUE",
            "CREATE CONSTRAINT IF NOT EXISTS FOR (cd:Card)        REQUIRE cd.card_number   IS UNIQUE",
            "CREATE CONSTRAINT IF NOT EXISTS FOR (m:Merchant)     REQUIRE m.merchant_name  IS UNIQUE",
            "CREATE CONSTRAINT IF NOT EXISTS FOR (co:Country)     REQUIRE co.country_code  IS UNIQUE",
        ]
        with self._driver.session(database="84d82a39") as session:
            for cypher in constraints:
                session.run(cypher)

    def write_stream(self, df, checkpoint_path: str):
        selected_df = df.select(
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
        )

        query = selected_df.writeStream \
            .format("org.neo4j.spark.DataSource") \
            .option("url", self.uri) \
            .option("authentication.type", "basic") \
            .option("authentication.basic.username", self.username) \
            .option("authentication.basic.password", self.password) \
            .option("query", UPSERT_TRANSACTION_CYPHER) \
            .option("checkpointLocation", checkpoint_path) \
            .outputMode("append") \
            .start()
            
        return query