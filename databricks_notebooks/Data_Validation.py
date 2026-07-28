# Databricks notebook source
from pyspark.sql.functions import *


# COMMAND ----------

S3_BUCKET = "s3://retailhub-data/datasets"

# COMMAND ----------

def validate_row_count(df):
    row_count = df.count()

    if row_count == 0:
        raise Exception("dataset is empty")

    print(f"Row count: {row_count}")

# COMMAND ----------

def validate_duplicates(df, primary_key):

    duplicate_count = (
        df.groupBy(primary_key)
        .count()
        .filter(col("count") > 1)
        .count()
    )
    if duplicate_count > 0:
        raise Exception(f"Duplicate records found in {primary_key}")

    print("No dupliacte records")

# COMMAND ----------

def validate_nulls(df, required_columns):

    for column in required_columns:

        null_count = (df.filter(col(column).isNull()).count())
        if null_count > 0:
            raise Exception(f"{column} contains {null_count} NULL values")
        
        print(f"Required columns have no NULL values: {required_columns}")

# COMMAND ----------

orders_df = spark.read.format("csv")\
                    .option("header", True)\
                    .option("inferSchmea", True)\
                    .load(f"{S3_BUCKET}/olist_orders_dataset.csv")

# COMMAND ----------

orders_df.display()

# COMMAND ----------

validate_row_count(orders_df)

# COMMAND ----------

validate_duplicates(orders_df, "order_id")

# COMMAND ----------

validate_nulls(orders_df, ["order_id", "customer_id"])

# COMMAND ----------

order_items_df = spark.read.format("csv")\
                        .option("header", True)\
                        .option("inferSchema", True)\
                        .load(f"{S3_BUCKET}/olist_order_items_dataset.csv")

# COMMAND ----------

validate_duplicates(order_items_df, "order_id")

# COMMAND ----------

