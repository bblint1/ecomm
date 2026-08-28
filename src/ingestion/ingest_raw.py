import sys

from pyspark.sql import SparkSession
from delta.pip_utils import configure_spark_with_delta_pip
from pathlib import Path
from pyspark.sql.functions import input_file_name, current_timestamp

BASE_DIR = Path(__file__).resolve().parent.parent.parent
BRONZE_DIR = BASE_DIR / "data" / "bronze"
sys.path.append(str(BASE_DIR))
from src.utils.configs import get_spark_session

def ingest_events(spark):
    events_path = BASE_DIR / "data" / "raw" / "events.json"
    raw_events_df = spark.read.json(str(events_path))

    bronze_events_df = raw_events_df \
        .withColumn("ingestion_timestamp", current_timestamp()) \
        .withColumn("source_file", input_file_name())

    bronze_events_df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(str(BRONZE_DIR / "events"))
    
    return bronze_events_df

 
def ingest_customers(spark):
    customers_path = BASE_DIR / "data" / "raw" / "customers.csv"
    raw_customers_df = spark.read.csv(str(customers_path), header=True, inferSchema=True)

    bronze_customers_df = raw_customers_df \
        .withColumn("ingestion_timestamp", current_timestamp()) \
        .withColumn("source_file", input_file_name())

    bronze_customers_df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(str(BRONZE_DIR / "customers"))

    return bronze_customers_df 


def ingest_products(spark):
    products_path = BASE_DIR / "data" / "raw" / "products.json"
    raw_products_df = spark.read \
        .option("multiline", "true") \
        .json(str(products_path))

    bronze_products_df = raw_products_df \
        .withColumn("ingestion_timestamp", current_timestamp()) \
        .withColumn("source_file", input_file_name())

    bronze_products_df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(str(BRONZE_DIR / "products"))


    return bronze_products_df



if __name__ == "__main__":
    spark = get_spark_session()
    ingest_events(spark)
    ingest_customers(spark)
    ingest_products(spark)