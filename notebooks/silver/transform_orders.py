# Databricks notebook source
from pyspark.sql.functions import col, current_timestamp, lit, row_number
from pyspark.sql.window import Window
from pyspark.sql.utils import AnalysisException

from src.utils.spark_utils import create_database, get_spark, get_widget

spark = get_spark()

for name, default in {
    "bronze_orders_path": "dbfs:/mnt/ecom/dev/bronze/orders",
    "bronze_api_orders_path": "dbfs:/mnt/ecom/dev/bronze/api_orders",
    "bronze_stream_orders_path": "dbfs:/mnt/ecom/dev/bronze/stream_orders",
    "silver_orders_path": "dbfs:/mnt/ecom/dev/silver/orders",
    "database": "ecommerce_dev",
}.items():
    try:
        dbutils.widgets.text(name, default)
    except Exception:
        pass

bronze_orders_path = get_widget("bronze_orders_path", "dbfs:/mnt/ecom/dev/bronze/orders")
bronze_api_orders_path = get_widget("bronze_api_orders_path", "dbfs:/mnt/ecom/dev/bronze/api_orders")
bronze_stream_orders_path = get_widget("bronze_stream_orders_path", "dbfs:/mnt/ecom/dev/bronze/stream_orders")
silver_orders_path = get_widget("silver_orders_path", "dbfs:/mnt/ecom/dev/silver/orders")
database = get_widget("database", "ecommerce_dev")


def read_optional_delta(path, select_exprs):
    try:
        return spark.read.format("delta").load(path).selectExpr(*select_exprs)
    except AnalysisException:
        print(f"Skipping missing optional Delta path: {path}")
        return None


sql_orders = read_optional_delta(
    bronze_orders_path,
    [
        "order_id",
        "customer_id",
        "order_status",
        "cast(order_total as decimal(12,2)) as order_total",
        "order_ts",
        "'sql' as source_system",
        "_ingested_at",
    ],
)

api_orders = read_optional_delta(
    bronze_api_orders_path,
    [
        "order_id",
        "customer_id",
        "order_status",
        "cast(order_total as decimal(12,2)) as order_total",
        "order_ts",
        "'api' as source_system",
        "_ingested_at",
    ],
)

stream_orders = read_optional_delta(
    bronze_stream_orders_path,
    [
        "order_id",
        "customer_id",
        "event_type as order_status",
        "cast(order_total as decimal(12,2)) as order_total",
        "event_ts as order_ts",
        "'kafka' as source_system",
        "_ingested_at",
    ],
)

frames = [frame for frame in [sql_orders, api_orders, stream_orders] if frame is not None]
if not frames:
    raise ValueError("No Bronze order sources found. Run at least one Bronze ingestion job first.")

bronze = frames[0]
for frame in frames[1:]:
    bronze = bronze.unionByName(frame)

window = Window.partitionBy("order_id").orderBy(col("_ingested_at").desc())
silver = (
    bronze.filter(col("order_id").isNotNull())
    .filter(col("customer_id").isNotNull())
    .filter(col("order_total") >= 0)
    .withColumn("_row_number", row_number().over(window))
    .filter(col("_row_number") == 1)
    .drop("_row_number")
    .withColumn("is_streaming_order", col("source_system") == lit("kafka"))
    .withColumn("_transformed_at", current_timestamp())
)

create_database(spark, database)

(
    silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(silver_orders_path)
)

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {database}.silver_orders
    USING DELTA
    LOCATION '{silver_orders_path}'
    """
)

print(f"Silver orders transform completed: {silver.count()} rows -> {silver_orders_path}")
