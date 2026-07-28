# Databricks notebook source
from pyspark.sql import SparkSession
from pyspark.sql.functions import *

# COMMAND ----------

S3_BUCKET = "s3://retailhub-data/datasets"

# COMMAND ----------

orders_df = spark.read.format("csv")\
                        .option("header", True)\
                        .option("inferSchema", True)\
                        .load(f"{S3_BUCKET}/olist_orders_dataset.csv")

# COMMAND ----------

order_items_df = spark.read.format("csv")\
                        .option("header", True)\
                        .option("inferSchema", True)\
                        .load(f"{S3_BUCKET}/olist_order_items_dataset.csv")

# COMMAND ----------

order_items_df.display()

# COMMAND ----------

orders_df.display()

# COMMAND ----------

orders_df.show(5, truncate=False)

# COMMAND ----------

orders_df.printSchema()

# COMMAND ----------

orders_df.count()

# COMMAND ----------

len(orders_df.columns)

# COMMAND ----------

orders_df.describe().display()

# COMMAND ----------

print(f"Total rows : {orders_df.count()}")

# COMMAND ----------

print(f"Total Columns : {len(orders_df.columns)}")

# COMMAND ----------

# Missing values

orders_df.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in orders_df.columns
]).display()


# COMMAND ----------

# Duplicate orders

print("Duplicate order IDs: ",
      orders_df.count() - 
      orders_df.select("order_id").distinct().count()
      )

# COMMAND ----------

# Order status distribution

(orders_df.groupBy("order_status")
        .count()
        .orderBy("count", ascending=False)).display()

# COMMAND ----------

# Date range

orders_df.select(
    min("order_purchase_timestamp").alias("start_date"),
    max("order_purchase_timestamp").alias("end_date")
).display()

# COMMAND ----------

