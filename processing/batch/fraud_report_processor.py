# Author: Lim Wei He

from datetime import datetime, timedelta
import os

from matplotlib import ticker
import matplotlib.pyplot as plt
from pyspark.sql.functions import col, max, min, sum, avg, when, format_string, date_format, lit, rank, desc, row_number
from pyspark.sql.window import Window

from utils.spark_utils import SparkManager
from utils.config.hdfs_config import *
from utils.config.report_config import *

class FraudReportProcessor:
    def __init__(self):
        self.spark = SparkManager(job_type="batch").get_session()

        if not os.path.exists(HOUR_TREND_PATH):
            os.makedirs(HOUR_TREND_PATH, exist_ok=True)
        if not os.path.exists(WEEK_TREND_PATH):
            os.makedirs(WEEK_TREND_PATH, exist_ok=True)
        if not os.path.exists(COUNTRY_PATH):
            os.makedirs(COUNTRY_PATH, exist_ok=True)
        if not os.path.exists(MERCHANT_PATH):
            os.makedirs(MERCHANT_PATH, exist_ok=True)
    
    def _load_file(self, file_path):
        try:
            print("Loading dataset...")
            return self.spark.read.parquet(file_path)
            
        except Exception as e:
            print("[ERROR] Could not load processed data")
            input("\nPress Enter to return to menu...")
            return None
        
    def _get_date_range(self, df):
        date_range = df.agg(
            min("transaction_date").alias("start_date"),
            max("transaction_date").alias("end_date")
        ).collect()[0]

        return date_range["start_date"], date_range["end_date"]


    def plot_hourly_trend(self):         
        print("\n--- Hourly Fraud Analysis  ---")

        df = self._load_file(PROCESSED_TRANSACTION_PATH)
        if df is None:
            return

        start_date, end_date = self._get_date_range(df)

        is_valid = False
        while(not is_valid):
            print(f"\n* Available Date: [ {start_date} ] to [ {end_date} ]")
            date_input = input("Enter Date (YYYY-MM-DD): ")
                
            hourly_stats = df.filter(col("transaction_date") == date_input) \
                        .groupBy("transaction_hour") \
                        .agg(
                            sum(when(col("is_fraud") == False, 1).otherwise(0)).alias("legit_transactions"),
                            sum(when(col("is_fraud") == True, 1).otherwise(0)).alias("fraud_transactions"),
                            
                            avg(when(col("is_fraud") == False, col("amount_usd"))).alias("avg_amount_legit"),
                            avg(when(col("is_fraud") == True, col("amount_usd"))).alias("avg_amount_fraud")
                        ) \
                        .orderBy("transaction_hour")
            
            if hourly_stats.isEmpty():
                print(f"No data found for {date_input}.")
                input("\nPress Enter to continue...")
            else: is_valid = True

        total_row = hourly_stats.agg(
            sum("legit_transactions").alias("legit_transactions"),
            sum("fraud_transactions").alias("fraud_transactions"),
            avg("avg_amount_legit").alias("avg_amount_legit"),
            avg("avg_amount_fraud").alias("avg_amount_fraud"),
        ) \
        .withColumn("transaction_hour", lit("TOTAL")) \
        .select("transaction_hour", "legit_transactions","fraud_transactions","avg_amount_legit","avg_amount_fraud")

        final_stats = hourly_stats.union(total_row)

        print(f"\nHourly Fraud Analysis on {date_input}")

        final_stats.withColumn("Avg Legit Price (USD)", format_string("$%,.2f", col("avg_amount_legit"))) \
                    .withColumn("Avg Fraud Price (USD)", format_string("$%,.2f", col("avg_amount_fraud"))) \
                    .withColumnRenamed("transaction_hour", "Hour") \
                    .withColumnRenamed("legit_transactions", "Legit Transactions") \
                    .withColumnRenamed("fraud_transactions", "Fraud Transactions") \
                    .select("Hour", "Legit Transactions", "Avg Legit Price (USD)", "Fraud Transactions", "Avg Fraud Price (USD)") \
                    .show(25, truncate=False)
        
        print(f"\nchart generating...")
            
        pdf = hourly_stats.toPandas() 
        
        fig, ax1 = plt.subplots(figsize=(12, 6))

        ax1.set_xlabel('Hour of Day (0-23)', fontsize=12, fontweight='bold')
        ax1.set_ylabel('Number of Transactions', fontsize=12, fontweight='bold')
        
        ax1.plot(pdf['transaction_hour'], pdf['legit_transactions'], 
                color='blue', linestyle='solid', marker='o', markersize=4, linewidth=1, label='Legit Volume')
        ax1.plot(pdf['transaction_hour'], pdf['fraud_transactions'], 
                color='red', linestyle='solid', marker='o', markersize=4, linewidth=1, label='Fraud Volume')
                
        ax1.set_xticks(range(0, 24))
        ax1.legend(loc='upper left')

        ax2 = ax1.twinx()
        ax2.set_ylabel('Average Amount (USD)', fontsize=12, fontweight='bold')
        
        ax2.plot(pdf['transaction_hour'], pdf['avg_amount_legit'], 
                color='darkblue', linestyle='dashed', marker='o', markersize=4, linewidth=1, alpha=0.7, label='Avg Amount (Legit)')
        ax2.plot(pdf['transaction_hour'], pdf['avg_amount_fraud'], 
                color='darkred', linestyle='dashed', marker='o', markersize=4, linewidth=1, alpha=0.7, label='Avg Amount (Fraud)')
        
        ax2.legend(loc='upper right')
        
        plt.title(f"Line Plot of Fraud Analysis on {date_input}", fontsize=14, fontweight='bold')
        plt.grid(True, alpha=0.3)
        fig.tight_layout()

        print(f"Report generated for {date_input}.")
        file_path = f"{HOUR_TREND_PATH}/hourly_trend_{date_input}.png"
        plt.savefig(file_path, dpi=300) 
        plt.close(fig) 
        print(f"The graph saved at: {file_path}")

        input("\nPress Enter to continue...")

    def plot_weekly_trend(self):
        print("\n--- Weekly Fraud Analysis ---")
        
        df = self._load_file(PROCESSED_TRANSACTION_PATH)
        if df is None:
            return

        available_start_date, available_end_date = self._get_date_range(df)
        
        print(f"\n* Available Date: [ {available_start_date} ] to [ {available_end_date} ]")
        available_end_date = available_end_date.strftime("%Y-%m-%d")

        is_valid = False
        while(not is_valid):
            start_date_input = input("Enter the START Date of the week (YYYY-MM-DD): ")
        
            try:
                start_date = datetime.strptime(start_date_input, "%Y-%m-%d")
                end_date = start_date + timedelta(days=6)
                end_date = end_date.strftime("%Y-%m-%d")
                if(end_date <= available_end_date):
                    start_date = start_date.strftime("%Y-%m-%d")
                    is_valid = True
                else:
                    print("[ERROR] Unable to retrieve weekly data. Please confirm the start date is enough for a week.")    
            except ValueError:
                print("[ERROR] Invalid date format. Please use YYYY-MM-DD.")


        daily_stats = df.filter(col("transaction_date").between(start_date, end_date)) \
                    .withColumn("date_label", date_format(col("transaction_date"), "dd/MM (EEE)")) \
                    .groupBy("transaction_date", "date_label", "day_of_week") \
                    .agg(
                        sum(when(col("is_fraud") == False, 1).otherwise(0)).alias("legit_transactions"),
                        sum(when(col("is_fraud") == True, 1).otherwise(0)).alias("fraud_transactions"),
                        avg(when(col("is_fraud") == False, col("amount_usd"))).alias("avg_amount_legit"),
                        avg(when(col("is_fraud") == True, col("amount_usd"))).alias("avg_amount_fraud")
                    ) \
                    .orderBy("transaction_date")

        total_row = daily_stats.agg(
            sum("legit_transactions").alias("legit_transactions"),
            sum("fraud_transactions").alias("fraud_transactions"),
            avg("avg_amount_legit").alias("avg_amount_legit"),
            avg("avg_amount_fraud").alias("avg_amount_fraud")
        ) \
        .withColumn("transaction_date", lit("TOTAL")) \
        .withColumn("day_of_week", lit("------")) \

        total_row = total_row.select("transaction_date", "day_of_week", "legit_transactions", "fraud_transactions","avg_amount_legit","avg_amount_fraud")

        final_stats = daily_stats.select("transaction_date", "day_of_week", "legit_transactions", "fraud_transactions","avg_amount_legit","avg_amount_fraud") \
                                  .union(total_row)

        final_stats.withColumn("Avg Legit Price (USD)", format_string("$%,.2f", col("avg_amount_legit"))) \
                    .withColumn("Avg Fraud Price (USD)", format_string("$%,.2f", col("avg_amount_fraud"))) \
                    .withColumnRenamed("day_of_week", "Day") \
                    .withColumnRenamed("transaction_date", "Date") \
                    .withColumnRenamed("legit_transactions", "Legit Transactions") \
                    .withColumnRenamed("fraud_transactions", "Fraud Transactions") \
                    .select("Date", "Day", "Legit Transactions", "Avg Legit Price (USD)", "Fraud Transactions", "Avg Fraud Price (USD)") \
                    .show(truncate=False)
                
        print(f"\nchart generating...")

        pdf = daily_stats.toPandas() 
        
        fig, ax1 = plt.subplots(figsize=(12, 6))
        
        ax1.set_xlabel('Day of the Week', fontsize=12, fontweight='bold')
        ax1.set_ylabel('Number of Transactions', fontsize=12, fontweight='bold')
        
        ax1.plot(pdf['date_label'], pdf['legit_transactions'], 
                 color='blue', linestyle='solid', marker='o', markersize=4, linewidth=1, label='Legit Volume')
        ax1.plot(pdf['date_label'], pdf['fraud_transactions'], 
                 color='red', linestyle='solid', marker='o', markersize=4, linewidth=1, label='Fraud Volume')
                 
        ax1.legend(loc='upper left')
        
        ax2 = ax1.twinx()
        ax2.set_ylabel('Average Amount (USD)', fontsize=12, fontweight='bold')
        
        ax2.plot(pdf['date_label'], pdf['avg_amount_legit'], 
                 color='blue', linestyle='dashed', marker='o', markersize=4, linewidth=1, alpha=0.7, label='Avg Amount (Legit)')
        ax2.plot(pdf['date_label'], pdf['avg_amount_fraud'], 
                 color='red', linestyle='dashed', marker='o', markersize=4, linewidth=1, alpha=0.7, label='Avg Amount (Fraud)')
        
        ax2.legend(loc='upper right')
        
        plt.title(f"Line Plot of Weekly Fraud Analysis from {start_date} to {end_date}", fontsize=14, fontweight='bold')
        plt.grid(True, alpha=0.3)
        fig.tight_layout()

        file_path = f"{WEEK_TREND_PATH}/weekly_trend_{start_date}.png"
        plt.savefig(file_path, dpi=300) 
        plt.close(fig) 
        print(f"Report saved at: {file_path}")
        input("\nPress to continue...")

    def plot_merchant_analysis(self):        
        print("\n--- Merchant Category Fraud Analysis ---")

        df = self._load_file(PROCESSED_MERCHANT_PATH)
        if df is None:
            return

        start_date, end_date = self._get_date_range(df)

        is_valid = False
        while(not is_valid):
            print(f"\n* Available Date: [ {start_date} ] to [ {end_date} ]")
            start_input = input("Enter Start Date (YYYY-MM-DD): ")
            end_input = input("Enter End Date   (YYYY-MM-DD): ")

            period_df = df.filter(col("transaction_date").between(start_input, end_input))

            detail_df = period_df.groupBy("merchant_category", "merchant_type", "high_risk_merchant").agg(
                sum("legit").alias("legit"),
                sum("fraud").alias("fraud")
            )
            
            cat_totals_df = period_df.groupBy("merchant_category").agg(
                sum("legit").alias("cat_legit"),
                sum("fraud").alias("cat_fraud")
            )

            window_rank = Window.orderBy(desc("cat_fraud"))
            cat_totals_df = cat_totals_df.withColumn("cat_rank", rank().over(window_rank))

            if cat_totals_df.isEmpty():
                print(f"No data found from {start_input} to {end_input}.")
                input("\nPress Enter to continue...")
            else: 
                is_valid = True

        print(f"\nMerchant Category Fraud Analysis from {start_input} to {end_input}")

        joined_df = detail_df.join(cat_totals_df, "merchant_category")

        detail_formatted = joined_df.select(
            col("cat_rank").alias("sort_rank"),
            lit(0).alias("is_total"),
            col("cat_rank").cast("string").alias("No"),
            col("merchant_category").alias("Category"),
            col("merchant_type").cast("string").alias("Type"),
            col("high_risk_merchant").cast("string").alias("High Risk"),
            col("legit").alias("Legit Transactions"),
            col("fraud").alias("Fraud Transactions"),
            col("fraud").alias("sort_fraud")
        )

        totals_formatted = cat_totals_df.select(
            col("cat_rank").alias("sort_rank"),
            lit(1).alias("is_total"),
            lit("TOTAL").alias("No"),
            lit("------").alias("Category"),
            lit("------").alias("Type"),
            lit("------").alias("High Risk"),
            col("cat_legit").alias("Legit Transactions"),
            col("cat_fraud").alias("Fraud Transactions"),
            lit(-1).alias("sort_fraud") 
        )

        combined_df = detail_formatted.unionByName(totals_formatted)

        window_blank = Window.partitionBy("sort_rank").orderBy("is_total", desc("sort_fraud"))
        final_table = combined_df.withColumn("row_num", row_number().over(window_blank))

        final_table = final_table.withColumn("No", when((col("row_num") > 1) & (col("is_total") == 0), " ").otherwise(col("No"))) \
                                 .withColumn("Category", when((col("row_num") > 1) & (col("is_total") == 0), " ").otherwise(col("Category")))
        
        final_table.orderBy("sort_rank", "is_total", desc("sort_fraud")) \
                   .select("No", "Category", "Type", "High Risk", "Legit Transactions", "Fraud Transactions") \
                   .show(50, truncate=False)
        
        print(f"\nchart generating...")

        chart_stats = period_df.groupBy("merchant_category", "merchant_type").agg(
                sum("fraud").alias("fraud_transactions")
        )

        pdf = chart_stats.toPandas() 
        
        pivot_df = pdf.pivot(index='merchant_category', columns='merchant_type', values='fraud_transactions').fillna(0)
        
        pivot_df['total_fraud'] = pivot_df.sum(axis=1)
        pivot_df = pivot_df.sort_values('total_fraud', ascending=False).drop(columns=['total_fraud'])
        
        fig, ax1 = plt.subplots(figsize=(14, 7))

        pivot_df.plot(kind='bar', stacked=True, ax=ax1, width=0.7, colormap='tab20', edgecolor='black', linewidth=0.5)

        ax1.set_xlabel('Merchant Category', fontsize=12, fontweight='bold')
        ax1.set_ylabel('Number of Fraud Transactions', fontsize=12, fontweight='bold')
        
        plt.xticks(rotation=45, ha='right')
        
        ax1.legend(title='Merchant Type', bbox_to_anchor=(1.01, 1), loc='upper left')
        
        plt.title(f"Fraud Analysis by Merchant Category & Type ({start_input} to {end_input})", fontsize=14, fontweight='bold')
        plt.grid(axis='y', alpha=0.3)
        fig.tight_layout()

        print(f"Report generated from {start_input} to {end_input}.")

        file_path = f"{MERCHANT_PATH}/merchant_{start_input}_{end_input}.png"
        plt.savefig(file_path, dpi=300) 
        plt.close(fig) 
        
        print(f"The graph saved at: {file_path}")

        input("\nPress Enter to continue...")

    def plot_country_fraud_analysis(self):        
        print("\n--- Country Fraud Analysis ---")

        df = self._load_file(PROCESSED_COUNTRY_PATH)
        if df is None:
            return

        start_date, end_date = self._get_date_range(df)

        is_valid = False
        while(not is_valid):
            print(f"\n* Available Date: [ {start_date} ] to [ {end_date} ]")
            start_input = input("Enter Start Date (YYYY-MM-DD): ")
            end_input = input("Enter End Date   (YYYY-MM-DD): ")
                
            period_df = df.filter(col("transaction_date").between(start_input, end_input))
            
            country_stats = period_df.groupBy("country") \
                .agg(
                    sum("legit_transactions").alias("legit_transactions"),
                    sum("fraud_transactions").alias("fraud_transactions"),
                    sum("total_fraud_amount").alias("total_fraud_amount")
                ) \
                .orderBy(col("total_fraud_amount").desc())

            if country_stats.isEmpty():
                print(f"No data found from {start_input} to {end_input}.")
                input("\nPress to continue...")
            else: 
                is_valid = True

        print(f"\nTop High-Risk Countries from {start_input} to {end_input}")
        
        display_stats = country_stats.withColumn("Total Fraud Price (USD)", format_string("$%,.2f", col("total_fraud_amount"))) \
                    .withColumnRenamed("country", "Country") \
                    .withColumnRenamed("legit_transactions", "Legit Transactions") \
                    .withColumnRenamed("fraud_transactions", "Fraud Transactions") \
                    .select("Country", "Legit Transactions", "Fraud Transactions", "Total Fraud Price (USD)")
                    
        display_stats.show(20, truncate=False)
        
        print(f"\nchart generating...")
            
        pdf = country_stats.limit(15).toPandas() 
        pdf = pdf.fillna(0)
        
        pdf = pdf.sort_values("total_fraud_amount", ascending=True)
        
        fig, ax1 = plt.subplots(figsize=(12, 8))

        bars = ax1.barh(pdf['country'], pdf['total_fraud_amount'], color='darkred', height=0.7, edgecolor='black')

        ax1.set_xlabel('Total Fraud Amount (USD)', fontsize=12, fontweight='bold')
        ax1.set_ylabel('Country', fontsize=12, fontweight='bold')

        ax1.xaxis.set_major_formatter(ticker.FuncFormatter(lambda x, pos: f"${int(x):,}"))

        for i, bar in enumerate(bars):
            txn_count = int(pdf.iloc[i]['fraud_transactions'])

            ax1.text(
                bar.get_width() + (bar.get_width() * 0.01), 
                bar.get_y() + bar.get_height() / 2,         
                f"{txn_count:,} txns",                      
                va='center', ha='left', fontsize=10, fontweight='bold', color='black'
            )

        plt.title(f"Countries by Total Fraud Amount ({start_input} to {end_input})", fontsize=14, fontweight='bold')
        
        plt.grid(axis='x', linestyle='--', alpha=0.5)
        
        ax1.set_xlim(right=pdf['total_fraud_amount'].max() * 1.15) 
        
        fig.tight_layout()

        print(f"Report generated from {start_input} to {end_input}.")
        
        import os
        os.makedirs("reports", exist_ok=True)
        file_path = f"{COUNTRY_PATH}/country_analysis_{start_input}_{end_input}.png"
        plt.savefig(file_path, dpi=300) 
        plt.close(fig) 
        
        print(f"The graph saved at: {file_path}")

        input("\nPress Enter to continue...")