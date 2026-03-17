class CurrencyRepository:
    def __init__(self, spark):
        self.spark = spark

    def load_rates(self, path):
        return self.spark.read.option("multiLine", "true").json(path)