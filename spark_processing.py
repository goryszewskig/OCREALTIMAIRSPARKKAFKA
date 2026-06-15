import os
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType

logging.basicConfig(level=logging.INFO, format='%(asctime)s:%(funcName)s:%(levelname)s:%(message)s')
logger = logging.getLogger("spark_structured_streaming")

KAFKA_BROKERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka_broker_1:19092,kafka_broker_2:19093,kafka_broker_3:19094")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "names_topic")

def initialize_spark_session(app_name, access_key, secret_key):
    try:
        spark = (SparkSession
                 .builder
                 .appName(app_name)
                 .config("spark.hadoop.fs.s3a.access.key", access_key)
                 .config("spark.hadoop.fs.s3a.secret.key", secret_key)
                 .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
                 .config("spark.sql.streaming.stateStore.stateSchemaCheck", "false")
                 .config("spark.sql.streaming.metricsEnabled", "true")
                 .getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        logger.info("Spark session initialized successfully")
        return spark
    except Exception as e:
        logger.error(f"Spark session initialization failed: {e}")
        raise

def get_streaming_dataframe(spark, brokers, topic):
    try:
        df = (spark
              .readStream
              .format("kafka")
              .option("kafka.bootstrap.servers", brokers)
              .option("subscribe", topic)
              .option("startingOffsets", "earliest")
              .option("failOnDataLoss", "false")
              .load())
        logger.info("Streaming dataframe fetched successfully")
        return df
    except Exception as e:
        logger.error(f"Failed to fetch streaming dataframe: {e}")
        raise

def transform_streaming_data(df):
    schema = StructType([
        StructField("name", StringType(), False),
        StructField("gender", StringType(), False),
        StructField("address", StringType(), False),
        StructField("city", StringType(), False),
        StructField("nation", StringType(), False),
        StructField("zip", StringType(), False),
        StructField("latitude", FloatType(), False),
        StructField("longitude", FloatType(), False),
        StructField("email", StringType(), False)
    ])
    transformed_df = (df
                      .selectExpr("CAST(value AS STRING)")
                      .select(from_json(col("value"), schema).alias("data"))
                      .select("data.*"))
    return transformed_df

def initiate_streaming_to_bucket(df, path, checkpoint_location):
    logger.info("Initiating streaming process...")
    stream_query = (df.writeStream
                    .format("parquet")
                    .outputMode("append")
                    .option("path", path)
                    .option("checkpointLocation", checkpoint_location)
                    .option("numRows", "20")
                    .option("truncate", "false")
                    .start())
    for query in stream_query.sparkSession.streams.active:
        logger.info(f"Streaming query running: {query.name} [id={query.id}]")
    try:
        stream_query.awaitTermination()
    except Exception as e:
        logger.error(f"Streaming query terminated with error: {e}")
        raise

def main():
    app_name = "SparkStructuredStreamingToS3"
    access_key = os.environ.get("AWS_ACCESS_KEY")
    secret_key = os.environ.get("AWS_SECRET_KEY")
    bucket = os.environ.get("AWS_BUCKET")

    if not all([access_key, secret_key, bucket]):
        logger.error("Missing AWS_ACCESS_KEY, AWS_SECRET_KEY, or AWS_BUCKET environment variables.")
        return

    path = f"{bucket}/output/"
    checkpoint_location = f"{bucket}/checkpoint/"

    spark = initialize_spark_session(app_name, access_key, secret_key)
    df = get_streaming_dataframe(spark, KAFKA_BROKERS, KAFKA_TOPIC)
    transformed_df = transform_streaming_data(df)
    initiate_streaming_to_bucket(transformed_df, path, checkpoint_location)

if __name__ == "__main__":
    main()
