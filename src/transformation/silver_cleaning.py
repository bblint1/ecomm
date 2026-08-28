import sys

from pyspark.sql import SparkSession, Window
from delta.pip_utils import configure_spark_with_delta_pip
from pathlib import Path
from pyspark.sql.functions import concat_ws, date_format, initcap, input_file_name, current_timestamp, col, row_number, to_timestamp, to_date, hour, lower, trim, contains, datediff, upper, cast, when

BASE_DIR = Path(__file__).resolve().parent.parent.parent
BRONZE_DIR = BASE_DIR / "data" / "bronze"

sys.path.append(str(BASE_DIR))
from src.utils.configs import get_spark_session
1


def ingest_events(spark):
    events_path = BRONZE_DIR / "events"
    bronze_events_df = spark.read \
        .format("delta") \
        .load(str(events_path))

    VALID_EVENTS = ["page_view", "search", "add_to_cart", "checkout_start", "purchase"]

    silver_events_df = bronze_events_df \
        .dropDuplicates(["event_id"]) \
        .withColumn("event_timestamp", to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ss")) \
        .withColumn("event_date", to_date("event_timestamp")) \
        .withColumn("event_hour", hour("event_timestamp")) \
        .withColumn("day_name", date_format("event_timestamp", "EEEE")) \
        .drop("timestamp") \
        .withColumn("is_weekend", col("day_name").isin("Saturday, Sunday")) \
        .filter(col("event_type").isin(VALID_EVENTS)) \
        .withColumn("is_business_hours", col("event_hour").between(9, 17)) \
        .withColumn("is_mobile", col("device") == "mobile")

    silver_events_df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(str(BASE_DIR / "data" / "silver" / "events"))
    
    return silver_events_df

 
def ingest_customers(spark):
    customers_path = BRONZE_DIR / "customers"
    bronze_customers_df = spark.read \
        .format("delta") \
        .load(str(customers_path))

    windows_spec = Window.partitionBy("customer_id").orderBy(col("ingestion_timestamp").desc())

    silver_customers_df = bronze_customers_df \
        .withColumn("row_number", row_number().over(windows_spec)) \
        .filter(col("row_number") == 1) \
        .drop("row_number") \
        .withColumn("first_name", initcap(col("first_name"))) \
        .withColumn("last_name", initcap(col("last_name"))) \
        .withColumn("full_name", concat_ws(" ", col("first_name"), col("last_name"))) \
        .withColumn("email", lower(trim(col("email")))) \
        .filter(col("email").contains("@")) \
        .withColumn("signup_date", to_date("signup_date", "yyyy-MM-dd HH:mm:ss")) \
        .withColumn("account_age_days", datediff(current_timestamp(), "signup_date")) \
        .withColumn("is_active", col("account_age_days") <= 365) \
        .withColumn("country", upper(col("country")))

    silver_customers_df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(str(BASE_DIR / "data" / "silver" / "customers"))

    return silver_customers_df


def ingest_products(spark):
    products_path = BRONZE_DIR / "products"
    bronze_products_df = spark.read \
        .format("delta") \
        .load(str(products_path))

    windows_spec = Window.partitionBy("product_id").orderBy(col("ingestion_timestamp").desc())

    silver_products_df = bronze_products_df \
        .withColumn("row_number", row_number().over(windows_spec)) \
        .filter(col("row_number") == 1) \
        .drop("row_number") \
        .withColumn("price", col("price").cast("decimal(10,2)")) \
        .withColumn("cost", col("cost").cast("decimal(10,2)")) \
        .filter((col("price") >= 0) & (col("cost") >= 0)) \
        .withColumn("profit_margin", (col("price") - col("cost")) / col("price")) \
        .withColumn("is_profitable", col("profit_margin") > 0) \
        .withColumns("is_available", col("stock_quantity") > 0) \
        .withColumn(
            "stock_status",
            when(col("stock_quantity") == 0, "OUT_OF_STOCK")
            .when(col("stock_quantity") < 20, "LOW_STOCK")
            .otherwise("IN_STOCK")
        ) \
        .withColumn(
            "price_tier",
            when(col("price") < 20, "BUDGET")
            .when((col("price") >= 20) & (col("price") < 100), "MID_RANGE")
            .otherwise("PREMIUM")
        )        

    
    silver_products_df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(str(BASE_DIR / "data" / "silver" / "products"))

    return silver_products_df



if __name__ == "__main__":
    spark = get_spark_session()
    ingest_events(spark)
    ingest_customers(spark)
    ingest_products(spark)