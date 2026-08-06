# Databricks notebook source
from pyspark.sql.functions import col, current_timestamp, explode, from_json, input_file_name
from pyspark.sql.types import ArrayType, DecimalType, IntegerType, StringType, StructField, StructType, TimestampType

from src.utils.spark_utils import create_database, get_spark, get_widget

spark = get_spark()

for name, default in {
    "source_api_orders_path": "dbfs:/mnt/ecom/dev/landing/api/orders/*/*/orders.json",
    "bronze_api_orders_path": "dbfs:/mnt/ecom/dev/bronze/api_orders",
    "database": "ecommerce_dev",
}.items():
    try:
        dbutils.widgets.text(name, default)
    except Exception:
        pass

source_api_orders_path = get_widget("source_api_orders_path", "dbfs:/mnt/ecom/dev/landing/api/orders/*/*/orders.json")
bronze_api_orders_path = get_widget("bronze_api_orders_path", "dbfs:/mnt/ecom/dev/bronze/api_orders")
database = get_widget("database", "ecommerce_dev")

order_schema = ArrayType(
    StructType(
        [
            StructField("order_id", IntegerType(), False),
            StructField("customer_id", IntegerType(), False),
            StructField("order_status", StringType(), False),
            StructField("order_total", DecimalType(12, 2), False),
            StructField("order_ts", TimestampType(), False),
        ]
    )
)

orders = (
    spark.read.text(source_api_orders_path)
    .select(from_json(col("value"), order_schema).alias("orders"), input_file_name().alias("_source_file"))
    .select(explode("orders").alias("order"), "_source_file")
    .select("order.*", "_source_file")
    .withColumn("_ingested_at", current_timestamp())
)

create_database(spark, database)

(
    orders.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(bronze_api_orders_path)
)

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {database}.bronze_api_orders
    USING DELTA
    LOCATION '{bronze_api_orders_path}'
    """
)

print(f"Bronze API orders ingestion completed: {orders.count()} rows -> {bronze_api_orders_path}")
