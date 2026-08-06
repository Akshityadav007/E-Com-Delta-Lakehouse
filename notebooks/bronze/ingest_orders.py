# Databricks notebook source
from pyspark.sql.functions import current_timestamp, input_file_name
from pyspark.sql.types import DecimalType, IntegerType, StringType, StructField, StructType, TimestampType

from src.utils.spark_utils import create_database, get_spark, get_widget

spark = get_spark()

for name, default in {
    "source_orders_path": "dbfs:/mnt/ecom/dev/landing/sql/orders/*/*/orders.csv",
    "bronze_orders_path": "dbfs:/mnt/ecom/dev/bronze/orders",
    "database": "ecommerce_dev",
}.items():
    try:
        dbutils.widgets.text(name, default)
    except Exception:
        pass

source_orders_path = get_widget("source_orders_path", "dbfs:/mnt/ecom/dev/landing/sql/orders/*/*/orders.csv")
bronze_orders_path = get_widget("bronze_orders_path", "dbfs:/mnt/ecom/dev/bronze/orders")
database = get_widget("database", "ecommerce_dev")

orders_schema = StructType(
    [
        StructField("order_id", IntegerType(), False),
        StructField("customer_id", IntegerType(), False),
        StructField("order_status", StringType(), False),
        StructField("order_total", DecimalType(12, 2), False),
        StructField("order_ts", TimestampType(), False),
    ]
)

orders = (
    spark.read.option("header", True)
    .schema(orders_schema)
    .csv(source_orders_path)
    .withColumn("_source_file", input_file_name())
    .withColumn("_ingested_at", current_timestamp())
)

create_database(spark, database)

(
    orders.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(bronze_orders_path)
)

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {database}.bronze_orders
    USING DELTA
    LOCATION '{bronze_orders_path}'
    """
)

print(f"Bronze SQL orders ingestion completed: {orders.count()} rows -> {bronze_orders_path}")
