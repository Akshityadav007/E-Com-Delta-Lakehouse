# Databricks notebook source
from pyspark.sql.functions import col, current_timestamp, from_json
from pyspark.sql.types import DecimalType, IntegerType, StringType, StructField, StructType, TimestampType

from src.utils.spark_utils import create_database, get_spark, get_widget

spark = get_spark()

for name, default in {
    "kafka_bootstrap_servers": "localhost:19092",
    "kafka_orders_topic": "ecommerce.orders.events",
    "bronze_stream_orders_path": "dbfs:/mnt/ecom/dev/bronze/stream_orders",
    "stream_checkpoint_path": "dbfs:/mnt/ecom/dev/checkpoints/stream_orders",
    "database": "ecommerce_dev",
}.items():
    try:
        dbutils.widgets.text(name, default)
    except Exception:
        pass

kafka_bootstrap_servers = get_widget("kafka_bootstrap_servers", "localhost:19092")
kafka_orders_topic = get_widget("kafka_orders_topic", "ecommerce.orders.events")
bronze_stream_orders_path = get_widget("bronze_stream_orders_path", "dbfs:/mnt/ecom/dev/bronze/stream_orders")
stream_checkpoint_path = get_widget("stream_checkpoint_path", "dbfs:/mnt/ecom/dev/checkpoints/stream_orders")
database = get_widget("database", "ecommerce_dev")

event_schema = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("order_id", IntegerType(), False),
        StructField("customer_id", IntegerType(), False),
        StructField("event_type", StringType(), False),
        StructField("order_total", DecimalType(12, 2), False),
        StructField("event_ts", TimestampType(), False),
    ]
)

raw_events = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
    .option("subscribe", kafka_orders_topic)
    .option("startingOffsets", "latest")
    .load()
)

events = (
    raw_events.select(
        col("key").cast("string").alias("message_key"),
        from_json(col("value").cast("string"), event_schema).alias("event"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
    )
    .select("message_key", "event.*", "topic", "partition", "offset", "kafka_timestamp")
    .withColumn("_ingested_at", current_timestamp())
)

create_database(spark, database)

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {database}.bronze_stream_orders (
      message_key STRING,
      event_id STRING,
      order_id INT,
      customer_id INT,
      event_type STRING,
      order_total DECIMAL(12, 2),
      event_ts TIMESTAMP,
      topic STRING,
      partition INT,
      offset BIGINT,
      kafka_timestamp TIMESTAMP,
      _ingested_at TIMESTAMP
    )
    USING DELTA
    LOCATION '{bronze_stream_orders_path}'
    """
)

(
    events.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", stream_checkpoint_path)
    .trigger(processingTime="30 seconds")
    .toTable(f"{database}.bronze_stream_orders")
)
