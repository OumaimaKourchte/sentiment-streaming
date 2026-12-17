"""Kafka -> zone BRONZE : messages bruts en Parquet."""

from pyspark.sql import functions as F
from common import get_spark, KAFKA, BRONZE_PATH, LAKE

spark = get_spark("bronze_ingest")
spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("subscribe", "posts")
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

bronze = raw.select(
    F.col("value").cast("string").alias("raw_json"),
    "topic",
    "partition",
    "offset",
    F.col("timestamp").alias("kafka_ts"),
    F.to_date("timestamp").alias("ingest_date")
)

query = (
    bronze.writeStream
    .format("parquet")
    .option("path", BRONZE_PATH)
    .option("checkpointLocation", f"{LAKE}/checkpoints/bronze")
    .partitionBy("ingest_date")
    .trigger(processingTime="30 seconds")
    .start()
)

query.awaitTermination()