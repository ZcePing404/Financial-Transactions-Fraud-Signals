# neo4j_utils.py
from neo4j import GraphDatabase
import logging

logger = logging.getLogger(__name__)


class Neo4jManager:
    """
    Manages a Neo4j Aura driver instance (singleton-style).
    Usage:
        neo4j_manager = Neo4jManager(uri, username, password)
        driver = neo4j_manager.get_driver()
        neo4j_manager.close()
    """

    def __init__(self, uri: str, username: str, password: str):
        """
        Args:
            uri:      Neo4j Aura connection URI  e.g. "neo4j+s://<id>.databases.neo4j.io"
            username: typically "neo4j"
            password: the password shown when you created the Aura instance
        """
        self._driver = GraphDatabase.driver(uri, auth=(username, password))
        logger.info("Neo4j driver initialised.")

    def get_driver(self):
        return self._driver

    def verify_connectivity(self):
        self._driver.verify_connectivity()
        logger.info("Neo4j Aura connectivity verified.")

    def close(self):
        if self._driver:
            self._driver.close()
            logger.info("Neo4j driver closed.")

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
        logger.info("Neo4j constraints created.")