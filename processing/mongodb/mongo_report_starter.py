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
            print("1. Global Spending Report")
            print("2. High Risk customer report")
            print("3. Return to Main System (Exit)")
            print("-"*45)
            
            choice = input("\nSelect an option (1-3): ")

            if choice == '1':
                self.show_country_spending_report()
            elif choice == '2':
                self.show_high_risk_customer_report()
            elif choice == '3':
                print("Exiting reporting module...")
                break
            else:
                input("Invalid choice. Press Enter to try again...")

    def show_country_spending_report(self):
            self.clear_screen()
            print("--- Global Spending Report ---")
            country_filter = input("\nFilter by a specific country (press enter for global overview): ")
            try:
                min_spend_input = input("Set a minimum transaction threshold (e.g 1000) [Default 0]:  ")
                min_spend = float(min_spend_input) if  min_spend_input else 0.0
            except ValueError:
                print("Invalid input. Showing all records.")
                min_spend = 0.0
            print(f"\nGathering data for {country_filter or  'all regions'}")

            data = self.repo.get_filtered_country_spending_report(country = country_filter, min_total = min_spend) 
            if not data:
                print("\nNo regions match the current criterias. Try lowering the minimum threshold")
            else:
                print(f"\n{'RANK':<5} | {'COUNTRY':<15} | {'TOTAL REVENUE':<18} | {'AVG TX'}")
                print("-" * 60)
                for i, item in enumerate(data, 1):
                    country_name = str(item.get('_id', 'N/A'))
                    total = item.get('total_spent', 0)
                    avg = item.get('avg_tx', 0)
                    print(f"{i:<5} | {country_name:<15} | ${total:>16,.2f} | ${avg:>12.2f}")
            input("\nPress Enter to return to menu...")     

    def show_high_risk_customer_report(self):
        self.clear_screen()
        print("--- High Risk Customers Report ---")

        try:
            burner_range =  float(input("\nEnter % range to classify BURNER (e.g 70): ") or 80 )
            comp_range = float(input("\nEnter % range to classify COMPROMISED (e.g 30):") or 40)
        except ValueError:
            burner_range = 80
            comp_range = 40
        print(f"\nAnalyzing: >{burner_range}% (Burner) | {comp_range}-{burner_range}% (Compromised) | <{comp_range}% (Partial)")
        data = self.repo.get_high_risk_customer_report(limit_n=20)
        
        if not data:
            print("\nNo high-risk patterns detected.")
        else:
            print(f"\n{'CUSTOMER ID':<15} | {'FRAUD LOSS':>12} | {'RISK SCORE':>10} | {'STATUS'}")
            print("-" * 75)
            
            for item in data:
                c_id = item.get('_id', 'Unknown')
                loss = item.get('fraud_loss', 0)
                score = item.get('risk_score', 0)
                
                # Categorize the risk type
                if score >= burner_range:
                    status = " SYNTHETIC/BURNER"
                elif score >= comp_range:
                    status = " MAJOR COMPROMISE"
                else:
                    status = " PARTIAL BREACH"
                
                print(f"{str(c_id):<15} | ${loss:>11,.2f} | {score:>9.1f}% | {status}")
    
        input("\nPress Enter to return to menu...")
                
    
        
    