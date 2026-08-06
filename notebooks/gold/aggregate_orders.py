# Databricks notebook source
from pyspark.sql.functions import count, current_timestamp, max as spark_max, round, sum as spark_sum

from src.utils.spark_utils import create_database, get_spark, get_widget

spark = get_spark()

for name, default in {
    "silver_orders_path": "dbfs:/mnt/ecom/dev/silver/orders",
    "gold_orders_by_customer_path": "dbfs:/mnt/ecom/dev/gold/orders_by_customer",
    "database": "ecommerce_dev",
}.items():
    try:
        dbutils.widgets.text(name, default)
    except Exception:
        pass

silver_orders_path = get_widget("silver_orders_path", "dbfs:/mnt/ecom/dev/silver/orders")
gold_orders_by_customer_path = get_widget(
    "gold_orders_by_customer_path",
    "dbfs:/mnt/ecom/dev/gold/orders_by_customer",
)
database = get_widget("database", "ecommerce_dev")

silver = spark.read.format("delta").load(silver_orders_path)

orders_by_customer = (
    silver.groupBy("customer_id")
    .agg(
        count("order_id").alias("order_count"),
        round(spark_sum("order_total"), 2).alias("total_order_value"),
        spark_max("order_ts").alias("last_order_ts"),
    )
    .withColumn("_aggregated_at", current_timestamp())
)

create_database(spark, database)

(
    orders_by_customer.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(gold_orders_by_customer_path)
)

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {database}.gold_orders_by_customer
    USING DELTA
    LOCATION '{gold_orders_by_customer_path}'
    """
)

print(
    f"Gold customer aggregation completed: "
    f"{orders_by_customer.count()} rows -> {gold_orders_by_customer_path}"
)
