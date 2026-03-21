from datetime import datetime, timedelta

from matplotlib import ticker
import matplotlib.pyplot as plt
from pyspark.sql.functions import col, max, min, sum, avg, when, format_string, date_format, lit, rank, desc, row_number
from pyspark.sql.window import Window

from utils.hdfs_utils import hdfs_manager
from utils.spark_utils import SparkManager

HOUR_TREND_PATH = "storage/reports/hour_trend/"
WEEK_TREND_PATH = "storage/reports/week_trend/"
MERCHANT_PATH = "storage/reports/merchant_analysis/"

class FraudReportProcessor:
    def __init__(self):
        self.spark = SparkManager(job_type="batch").get_session()
        self.processed_path = hdfs_manager.get_hdfs_url("processed") + "/transactions/*.parquet"
    
    def _load_file(self):
        try:
            print("Loading dataset...")
            return self.spark.read.parquet(self.processed_path)
            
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

        df = self._load_file()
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

        final_stats.withColumn("Avg Legit", format_string("$%,.2f", col("avg_amount_legit"))) \
                    .withColumn("Avg Fraud", format_string("$%,.2f", col("avg_amount_fraud"))) \
                    .withColumnRenamed("transaction_hour", "Hour") \
                    .withColumnRenamed("legit_transactions", "Legit Transactions") \
                    .withColumnRenamed("fraud_transactions", "Fraud Transactions") \
                    .select("Hour", "Legit Transactions", "Avg Legit", "Fraud Transactions", "Avg Fraud") \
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
        
        df = self._load_file()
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

        final_stats.withColumn("Avg Legit", format_string("$%,.2f", col("avg_amount_legit"))) \
                    .withColumn("Avg Fraud", format_string("$%,.2f", col("avg_amount_fraud"))) \
                    .withColumnRenamed("day_of_week", "Day") \
                    .withColumnRenamed("transaction_date", "Date") \
                    .withColumnRenamed("legit_transactions", "Legit Transactions") \
                    .withColumnRenamed("fraud_transactions", "Fraud Transactions") \
                    .select("Date", "Day", "Legit Transactions", "Avg Legit", "Fraud Transactions", "Avg Fraud") \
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

        df = self._load_file()
        if df is None:
            return

        start_date, end_date = self._get_date_range(df)

        is_valid = False
        while(not is_valid):
            print(f"\n* Available Date: [ {start_date} ] to [ {end_date} ]")
            start_input = input("Enter Start Date (YYYY-MM-DD): ")
            end_input = input("Enter End Date (YYYY-MM-DD): ")

            period_df = df.filter(col("transaction_date").between(start_input, end_input))

            detail_df = period_df.groupBy("merchant_category", "merchant_type", "high_risk_merchant").agg(
                sum(when(col("is_fraud") == False, 1).otherwise(0)).alias("legit"),
                sum(when(col("is_fraud") == True, 1).otherwise(0)).alias("fraud")
            )
            
            cat_totals_df = period_df.groupBy("merchant_category").agg(
                sum(when(col("is_fraud") == False, 1).otherwise(0)).alias("cat_legit"),
                sum(when(col("is_fraud") == True, 1).otherwise(0)).alias("cat_fraud")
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

        chart_stats = period_df.groupBy("merchant_category") \
            .agg(
                sum(when(col("is_fraud") == False, 1).otherwise(0)).alias("legit_transactions"),
                sum(when(col("is_fraud") == True, 1).otherwise(0)).alias("fraud_transactions")
            ) \
            .orderBy(col("fraud_transactions").desc())

        pdf = chart_stats.toPandas() 

        pdf = pdf.sort_values("fraud_transactions", ascending=True)
        
        pdf['legit_negative'] = pdf['legit_transactions'] * -1
        
        fig, ax1 = plt.subplots(figsize=(12, 8))

        ax1.set_xlabel('Number of Transactions', fontsize=12, fontweight='bold')
        ax1.set_ylabel('Merchant Category', fontsize=12, fontweight='bold')

        ax1.barh(pdf['merchant_category'], pdf['legit_negative'], 
                 color='blue', height=0.6, label='Legit Volume')
        ax1.barh(pdf['merchant_category'], pdf['fraud_transactions'], 
                 color='red', height=0.6, label='Fraud Volume')
        
        ax1.xaxis.set_major_formatter(ticker.FuncFormatter(lambda x, pos: f"{abs(int(x)):,}"))
        
        ax1.axvline(0, color='black', linewidth=1.5, linestyle='solid')

        ax1.legend(loc='upper right')
        
        plt.title(f"Butterfly Plot of Fraud vs Legit ({start_input} to {end_input})", fontsize=14, fontweight='bold')
        plt.grid(axis='x', alpha=0.3)
        fig.tight_layout()

        print(f"Report generated from {start_input} to {end_input}.")

        file_path = f"{MERCHANT_PATH}merchant_{start_input}_{end_input}.png"
        plt.savefig(file_path, dpi=300) 
        plt.close(fig) 
        
        print(f"The graph saved at: {file_path}")

        input("\nPress Enter to continue...")