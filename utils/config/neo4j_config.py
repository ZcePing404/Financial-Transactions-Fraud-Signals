NEO4J_URI = "neo4j+s://84d82a39.databases.neo4j.io"
NEO4J_USER = "84d82a39"
NEO4J_DATABASE = "84d82a39"
NEO4J_PASSWORD = "oDLcMOW4HL-7-EM1hKo0xil_qWKuQO0J9Vs3UHK7juI"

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

CONSTRAINTS = [
    "CREATE CONSTRAINT IF NOT EXISTS FOR (t:Transaction)  REQUIRE t.transaction_id IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (c:Customer)     REQUIRE c.customer_id    IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (cd:Card)        REQUIRE cd.card_number   IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (m:Merchant)     REQUIRE m.merchant_name  IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (co:Country)     REQUIRE co.country_code  IS UNIQUE",
]