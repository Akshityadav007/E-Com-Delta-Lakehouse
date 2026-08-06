# Databricks notebook source
from pyspark.sql.functions import col, current_timestamp, explode, from_json, input_file_name
from pyspark.sql.types import ArrayType, DecimalType, IntegerType, StringType, StructField, StructType

from src.utils.spark_utils import create_database, get_spark, get_widget

spark = get_spark()

for name, default in {
    "source_api_products_path": "dbfs:/mnt/ecom/dev/landing/api/products/*/*/products.json",
    "bronze_api_products_path": "dbfs:/mnt/ecom/dev/bronze/api_products",
    "database": "ecommerce_dev",
}.items():
    try:
        dbutils.widgets.text(name, default)
    except Exception:
        pass

source_api_products_path = get_widget("source_api_products_path", "dbfs:/mnt/ecom/dev/landing/api/products/*/*/products.json")
bronze_api_products_path = get_widget("bronze_api_products_path", "dbfs:/mnt/ecom/dev/bronze/api_products")
database = get_widget("database", "ecommerce_dev")

product_schema = ArrayType(
    StructType(
        [
            StructField("product_id", IntegerType(), False),
            StructField("sku", StringType(), False),
            StructField("product_name", StringType(), False),
            StructField("category", StringType(), False),
            StructField("unit_price", DecimalType(12, 2), False),
        ]
    )
)

products = (
    spark.read.text(source_api_products_path)
    .select(from_json(col("value"), product_schema).alias("products"), input_file_name().alias("_source_file"))
    .select(explode("products").alias("product"), "_source_file")
    .select("product.*", "_source_file")
    .withColumn("_ingested_at", current_timestamp())
)

create_database(spark, database)

(
    products.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(bronze_api_products_path)
)

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {database}.bronze_api_products
    USING DELTA
    LOCATION '{bronze_api_products_path}'
    """
)

print(f"Bronze API products ingestion completed: {products.count()} rows -> {bronze_api_products_path}")
