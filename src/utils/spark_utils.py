from pyspark.sql import SparkSession

def get_spark():
    active = SparkSession.getActiveSession()
    if active:
        return active
    return SparkSession.builder.appName("ecommerce-delta-lakehouse").getOrCreate()


def get_widget(name, default):
    try:
        value = dbutils.widgets.get(name)
        return value if value else default
    except Exception:
        return default


def create_database(spark, database):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
