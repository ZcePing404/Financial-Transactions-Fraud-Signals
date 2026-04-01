import os
from storage.neo4j_repository import Neo4jRepository

class Neo4jReportStarter:
    def __init__(self, repo: Neo4jRepository):
        self.repo = repo

    def clear_screen(self):
        os.system('cls' if os.name == 'nt' else 'clear')

    def display_menu_loop(self):
        while True:
            self.clear_screen()
            print("Neo4j Report Menu")
            print("=================")
            print("1. Fraud Customers Report")
            print("2. Transaction Relationship Report")
            print("3. High-Risk Merchants Report")
            print("0. Exit")

            choice = input("Enter your choice: ")

            if choice == "1":
                self.show_fraud_customers_report()
            elif choice == "2":
                self.show_transaction_relationship_report()
            elif choice == "3":
                self.show_high_risk_merchants_report()
            elif choice == "0":
                break
            else:
                input("Invalid choice. Press Enter to try again...")

    def show_fraud_customers_report(self):
        self.clear_screen()
        print("=== Fraud Customers Report ===\n")

        query = """
        MATCH (c:Customer)-[:FLAGGED_FOR_FRAUD]->(t:Transaction)
        RETURN c.customer_id AS CustomerID,
               t.transaction_id AS TransactionID,
               t.amount_usd AS AmountUSD,
               t.timestamp AS Timestamp
        ORDER BY t.timestamp DESC
        LIMIT 10
        """

        results = self.repo.run_query(query)

        if not results:
            print("No fraud data found.")
        else:
            for row in results:
                print(row)
        input("\nPress Enter to continue...")

    def show_transaction_relationship_report(self):
        self.clear_screen()
        print("=== Transaction Relationship Report ===\n")
        
        query = """
        MATCH (c:Customer)-[:OWNS]->(cd:Card)-[:MADE]->(t:Transaction)-[:AT]->(m:Merchant)-[:LOCATED_IN]->(co:Country)
        RETURN c.customer_id AS CustomerID,
               cd.card_number AS CardNumber,
               t.transaction_id AS TransactionID,
               t.amount_usd AS AmountUSD,
               m.merchant_name AS Merchant,
               co.country_code AS Country
        LIMIT 10
        """

        results = self.repo.run_query(query)
        
        if not results:
            print("No transaction data found.")
        else:
            for row in results:
                print(row)

        input("\nPress Enter to continue...")

    def show_high_risk_merchants_report(self):
        self.clear_screen()
        print("=== High-Risk Merchants Report ===\n")
        
        query = """
        MATCH (t:Transaction)-[:AT]->(m:Merchant)
        WHERE t.high_risk_merchant = true
        RETURN m.merchant_name AS Merchant,
               COUNT(t) AS HighRiskTransactions,
               SUM(t.amount_usd) AS TotalUSD
        ORDER BY HighRiskTransactions DESC
        LIMIT 10
        """
        results = self.repo.run_query(query)

        if not results:
            print("No high-risk merchants found.")
        else:
            for row in results:
                print(row)
        input("\nPress Enter to continue...")
        