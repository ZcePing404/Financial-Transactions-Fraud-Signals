import os
from processing.mongo_repo import MongoRepository

class ReportView:
    def __init__(self, repo: MongoRepository):
        self.repo = repo

    def clear_screen(self):
        # Keeps the terminal clean between reports
        os.system('cls' if os.name == 'nt' else 'clear')

    def display_menu_loop(self):
        """This is the main loop called by main.py"""
        while True:
            self.clear_screen()
            print("="*45)
            print("      TRANSACTION ANALYTICS DASHBOARD      ")
            print("="*45)
            print("1. Country Spending Report")
            print("2. Category Risk Report")
            print("3. Top Merchants Transactions")
            print("4. Top frauds in Country")
            print("5. Return to Main System (Exit)")
            print("-"*45)
            
            choice = input("\nSelect an option (1-5): ")

            if choice == '1':
                self.show_country_spending_report()
            elif choice == '2':
                self.show_category_risk_report()
            elif choice == '3' :
                self.show_merchant_volume_report()
            elif choice == '4' :
                self.show_fraud_by_country_report()
            elif choice == '5':
                print("Exiting reporting module...")
                break
            else:
                input("Invalid choice. Press Enter to try again...")

    def show_country_spending_report(self):
        self.clear_screen()
        print("\nFetching Country Spending Report...")
        data = self.repo.get_country_spending_report() 
        
        print(f"\n{'COUNTRY':<15} | {'TOTAL SPENT (USD)':<18} | {'AVG TX'}")
        print("-" * 50)
        for item in data:
            print(f"{str(item.get('_id', 'N/A')):<15} | ${item.get('total_spent', 0):>16.2f} | ${item.get('avg_tx', 0):.2f}")
        input("\nPress Enter to return to menu...")

    def show_category_risk_report(self):
        self.clear_screen()
        print("\nFetching Category Risk Report...")
        # FIX: Call the method from the repo
        data = self.repo.get_category_risk_report()
        
        print(f"\n{'CATEGORY':<20} | {'TRANSACTION COUNT':<15}")
        print("-" * 40)
        for item in data:
            print(f"{str(item.get('_id', 'Unknown')):<20} | {item.get('tx_count', 0):<15}")
        input("\nPress Enter to return to menu...")
    
    def show_merchant_volume_report(self):
            self.clear_screen()
            print("="*50)
            print("   REPORT: TOP MERCHANTS BY TRANSACTION VOLUME   ")
            print("="*50)
            
            # 1. Call the repo
            data = self.repo.get_merchant_volume_report()
            
            if not data:
                print("\nNo data found. Is the Spark stream running?")
            else:
                print(f"\n{'MERCHANT':<20} | {'TX COUNT':<10} | {'TOTAL USD'}")
                print("-" * 50)
                for item in data:
                    merchant = item.get('_id', 'Unknown')
                    count = item.get('transaction_count', 0)
                    total = item.get('total_volume', 0.0)
                    print(f"{str(merchant):<20} | {count:<10} | ${total:,.2f}")
            
            input("\nPress Enter to return to menu...")

    def show_fraud_by_country_report(self):
        self.clear_screen()
        print("="*50)
        print("      REPORT: GLOBAL FRAUD DISTRIBUTION      ")
        print("="*50)
        
        # 1. Call the repo
        data = self.repo.get_fraud_by_country()
        
        if not data:
            print("\nNo fraudulent transactions detected yet.")
        else:
            print(f"\n{'COUNTRY':<15} | {'FRAUD CASES':<12} | {'TOTAL LOSS'}")
            print("-" * 50)
            for item in data:
                country = item.get('_id', 'Unknown')
                count = item.get('fraud_count', 0)
                loss = item.get('total_fraud_loss', 0.0)
                print(f"{str(country):<15} | {count:<12} | ${loss:,.2f}")
        
        input("\nPress Enter to return to menu...")

    
    