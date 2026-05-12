# Spark needs a SparkSession context, it's the entry point, whithout it Spark won't work
import pyspark
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("KafkaSparkStreaming").getOrCreate())

from pyspark.sql.functions import col, from_json, current_timestamp, year, month, dayofmonth
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# Read Kafka (key, value (=bytes), topic, partition, offset, timestamp)
df_kafka = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "PUBLIC_IP_EC2:9092")
    .option("subscribe", "quickstart-events") # subscribe = kafka topic
    .option("startingOffsets", "latest")
    .load()
)

# Schema 
schema = StructType([
    StructField("Index", StringType()),
    StructField("Date", StringType()),
    StructField("Open", DoubleType()),
    StructField("High", DoubleType()),
    StructField("Low", DoubleType()),
    StructField("Close", DoubleType()),
    StructField("Adj Close", DoubleType()),
    StructField("Volume", DoubleType()),
    StructField("CloseUSD", DoubleType())
])

# Transformation 
parsed_df = (
    df_kafka
    .selectExpr("CAST(value as STRING) as json_value")
    .select(from_json(col("json_value"), schema).alias("data"))
    .select("data.*")
)

# 1. value (bytes) -> string
# 2. string -> structured JSON
# 3. we take back the columns = DataFrame

# Special path
parsed_df = (
    parsed_df
    .withColumn("_ingestion_timestamp", current_timestamp())
    .withColumn("year", year("_ingestion_timestamp"))
    .withColumn("month", month("_ingestion_timestamp"))
    .withColumn("day", dayofmonth("_ingestion_timestamp"))
)

# Write to S3
query = (
    parsed_df.writeStream
    .format("parquet") # more optimized than JSON
    .option("path", "s3a://kafka-realtime-bucket/stock_market/")
    .option("checkpointLocation", "s3a://kafka-realtime-bucket/checkpoints/stock_market/")
    .partitionBy("year", "month", "day") # will create automaticly : stock_market/year=2026/month=5/day=2/ 
    .outputMode("append") # we add data
    .start()
) # we cannot choose a specific file name

# Why checkpoints ?
# # Spark needs to know which Kafka message was already read
# Whithout it : duplicate and data loss

# Launch the stream = Spark continiously runs
query.awaitTermination()