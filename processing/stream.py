from SparkManager import SparkManager
from TransactionStreamProcessor import TransactionStreamProcessor
from CurrencyRepository import CurrencyRepository

import os
os.environ["PYSPARK_SUBMIT_ARGS"] = "--conf spark.pyspark.driver.python.signal.enabled=false pyspark-shell"


if __name__ == "__main__":

    HADOOP_HEADER = "hdfs://localhost:9000"
    
    KAFKA_BOOTSTRAP = "localhost:9092"
    TOPICS = "fraud-transactions,legit-transactions,singapore-transactions,usa-transactions"

    HADOOP_OUTPUT = f"{HADOOP_HEADER}/user/student/curated/transactions"
    INVALID_DF_HADOOP_OUTPUT = f"{HADOOP_HEADER}/user/student/curated/invalid_transactions"
    CHECKPOINT_DIR = f"{HADOOP_HEADER}/user/student/checkpoints/streaming_job"
    INVALID_CHECKPOINT = f"{HADOOP_HEADER}/user/student/checkpoints/invalid_transactions"
    DISPLAY_CHECKPOINT = f"{HADOOP_HEADER}/user/student/checkpoints/display_job"

    
    
    spark_manager = SparkManager()
    exchange_rate_repository = CurrencyRepository(spark_manager.get_session())
    exchange_rates_df = exchange_rate_repository.get_exchange_rate_table()
    processor = TransactionStreamProcessor(exchange_rates_df, spark_manager.get_session(), KAFKA_BOOTSTRAP)
    
    try:
        raw_stream = processor.read_from_kafka(TOPICS)
        parsed_and_flattened_df = processor.parse_and_flatten_stream_dataframe(raw_stream)
        valid_df, invalid_df = processor.check_dataframe_validity(parsed_and_flattened_df)
        save_invalid_df = processor.write_to_hadoop("json", invalid_df, INVALID_DF_HADOOP_OUTPUT, INVALID_CHECKPOINT)
        final_df = processor.transform_dataframe(valid_df)
        display_df = processor.shrink_df_for_display(final_df)
        query = processor.write_to_hadoop("parquet", final_df, HADOOP_OUTPUT, CHECKPOINT_DIR)
        display = processor.display_to_screen(display_df, DISPLAY_CHECKPOINT)
        
        spark_manager.get_session().streams.awaitAnyTermination()
        
    except KeyboardInterrupt:
        print("\nStopping all streaming queries...")
        active_spark = spark_manager.get_session()
        for q in active_spark.streams.active:
            q.stop()

    except Exception as e:
        print(f"[ERROR] An unexpected error occurred: {e}")