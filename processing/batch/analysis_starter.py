# Author: Lim Wei He

import os

from processing.batch.fraud_report_processor import FraudReportProcessor


class AnalysisStarter:
    def __init__(self):
        self.processor = FraudReportProcessor()

    def menu(self):
        choice = 1
        while choice != 0:
            os.system('clear')
            print("========== Fraud Analyst Terminal ==========")
            print("[1] Hourly Transaction Fraud Trend")
            print("[2] Weekly Transaction Fraud Trend")
            print("[3] Merchant Category Fraud Analysis")
            print("[4] Country Fraud Analysis")
            print("[0] Exit")
            
            choice = input("Select an option: ")
            
            if choice == '1':
                self.processor.plot_hourly_trend()
            elif choice == '2':
                self.processor.plot_weekly_trend()
            elif choice == '3':
                self.processor.plot_merchant_analysis()
            elif choice == '4':
                self.processor.plot_country_fraud_analysis()
            elif choice == '0':
                print("\nExiting Analyst Terminal.")
                break
            else:
                print("Invalid selection.")