import os
from storage.mongodb_repository import MongoDBRepository

class MongoReportStarter:
    def __init__(self, repo: MongoDBRepository):
        self.repo = repo

    def clear_screen(self):
        os.system('cls' if os.name == 'nt' else 'clear')

    def display_menu_loop(self):
        while True:
            self.clear_screen()
            print("="*45)
            print("      TRANSACTION ANALYTICS DASHBOARD      ")
            print("="*45)
            print("1. Country Spending Report")
            print("2. Category Risk Report")
            print("5. Return to Main System (Exit)")
            print("-"*45)
            
            choice = input("\nSelect an option (1-5): ")

            if choice == '1':
                self.show_country_spending_report()
            elif choice == '2':
                self.show_vip_customer_report()
            # elif choice == '3' :
            #     self.show_merchant_volume_report()
            # elif choice == '4' :
            #     self.show_fraud_by_country_report()
            elif choice == '5':
                print("Exiting reporting module...")
                break
            else:
                input("Invalid choice. Press Enter to try again...")

    def show_country_spending_report(self):
            self.clear_screen()
            print("--- Country Spending Report Configuration ---")
            country_filter = input("Enter a country to filter(Or leave Blank for all countries): ")
            try:
                min_spend_input = input("Enter minimum total spending threshold (default to 0 ): ")
                min_spend = float(min_spend_input) if  min_spend_input else 0.0
            except ValueError:
                print("Invalid amount entered. Using 0.0 instead.")
                min_spend = 0.0
            print("\nFetching Country Spending Report...")

            data = self.repo.get_filtered_country_spending_report(country = country_filter, min_total = min_spend) 
            if not data:
                print("\nNo data found matching those criteria")
            else:
                print(f"\n{'COUNTRY':<15} | {'TOTAL SPENT (USD)':<18} | {'AVG TX'}")
                print("-" * 50)
                for item in data:
                    country_name = str(item.get('_id', 'N/A'))
                    total = item.get('total_spent', 0)
                    avg = item.get('avg_tx', 0)
            input("\nPress Enter to return to menu...")

    def show_category_risk_report(self):
        self.clear_screen()
        print("\nFetching Category Risk Report...")

        data = self.repo.get_category_risk_report()
        
        print(f"\n{'CATEGORY':<20} | {'TRANSACTION COUNT':<15}")
        print("-" * 40)
        for item in data:
            print(f"{str(item.get('_id', 'Unknown')):<20} | {item.get('tx_count', 0):<15}")
        input("\nPress Enter to return to menu...")
    

    def show_vip_customer_report(limit, min_spend):
        self.clear_screen()
        print("---VIP Customer Discovery Report---")

        try:
            limit = int(input("How many top customers do you want to display?:" ) or 10)
            threshold = float(input("What is the threshold for a qualified VIP?: ")or 0)
        except:
            print("Invalid input! Using defaults (10 top customers and $0 minimum as VIP)")
            limit = 10
            threshold = 0
        
        print(f"\nChecking data for top {limit} customers....")
        data = self.repo.get_vip_customer_report(limit_n = limit, min_spend = threshold)

        if not data:
            print("No customers found with the selected criteria")
        else:
            print(f"\n{'RANK':<5} | {'CUSTOMER ID':<15} | {'TOTAL SPENT':<12} | {'TX COUNT':<8} | {'AVG TX'}")
        print("-" * 65)
        
        for index, item in enumerate(data, 1):
            c_id = item.get('_id', 'Unknown')
            total = item.get('total_spent', 0)
            count = item.get('transaction_count', 0)
            avg = item.get('avg_transaction', 0)
            
            print(f"{index:<5} | {str(c_id):<15} | ${total:>10.2f} | {count:<8} | ${avg:.2f}")

        input("\nPress Enter to return to menu...")
            

    
    