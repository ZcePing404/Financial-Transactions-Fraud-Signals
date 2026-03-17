from SparkManager import SparkManager
from TransactionStreamProcessor import TransactionStreamProcessor
from CurrencyRepository import CurrencyRepository

if __name__ == "__main__":
    
    KAFKA_BOOTSTRAP = "localhost:9092"
    TOPICS = "usd-transactions,sgd-transactions,legit-transactions,fraud-transactions"
    HADOOP_OUTPUT = "hdfs://localhost:9000/user/student/curated/transactions"
    INVALID_DF_HADOOP_OUTPUT = "hdfs://localhost:9000/user/student/curated/invalid_transactions"
    CHECKPOINT_DIR = "hdfs://localhost:9000/user/student/checkpoints/streaming_job"
    INVALID_CHECKPOINT = "hdfs://localhost:9000/user/student/checkpoints/invalid_transactions"
    DISPLAY_CHECKPOINT = "hdfs://localhost:9000/user/student/checkpoints/display_job"

    
    spark_manager = SparkManager()
    exchange_rate_repository = CurrencyRepository(spark_manager.get_session())
    exchange_rates = exchange_rate_repository.load_rates("exchangeRates.json")
    
    processor = TransactionStreamProcessor(exchange_rates, spark_manager.get_session(), KAFKA_BOOTSTRAP)

    raw_stream = processor.read_from_kafka(TOPICS)
    parsed_and_flattened_df = processor.parse_and_flatten_stream_dataframe(raw_stream)
    valid_df, invalid_df = processor.check_dataframe_validity(parsed_and_flattened_df)

    save_invalid_df = processor.write_to_hadoop("parquet", invalid_df, INVALID_DF_HADOOP_OUTPUT, INVALID_CHECKPOINT)

    final_df = processor.transform_dataframe(valid_df)
    
    query = processor.write_to_hadoop("parquet", final_df, HADOOP_OUTPUT, CHECKPOINT_DIR)
    
    display = processor.display_to_screen(final_df, DISPLAY_CHECKPOINT)
    query.awaitTermination()