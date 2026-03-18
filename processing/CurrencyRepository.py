from pyspark.sql.functions import broadcast

class CurrencyRepository:

    def __init__(self, spark_session):
        self.spark = spark_session
        file_path = "file:///home/student/Financial-Transactions-Fraud-Signals/processing/exchange_rates.json"
        self.exchange_rates_df = self.spark.read.option("multiLine", "true").json(file_path)

    
    def get_exchange_rate_table(self):    
        return broadcast(self.exchange_rates_df)
            
        
        