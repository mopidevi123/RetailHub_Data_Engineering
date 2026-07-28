# Databricks notebook source
from pyspark.sql.functions import *


# COMMAND ----------

CATALOG = "retailhub"
SCHEMA = "bronze"
S3_BUCKET = "s3://retailhub-data/datasets"

# COMMAND ----------

datasets = [
    {
        "source_file": "olist_orders_dataset.csv",
        "target_table": "orders",
        "primary_key": "order_id"
    },
    {
        "source_file": "olist_customers_dataset.csv",
        "target_table": "customers",
        "primary_key": "customer_id"
    },
    {
        "source_file": "olist_products_dataset.csv",
        "target_table": "products",
        "primary_key": "product_id"
    },
    {
        "source_file": "olist_order_items_dataset.csv",
        "target_table": "order_items",
        "primary_key": ["order_id", "order_item_id"]
    },
    {
        "source_file": "olist_order_payments_dataset.csv",
        "target_table": "payments",
        "primary_key": ["order_id", "payment_sequential"]
    },
    {
        "source_file": "olist_order_reviews_dataset.csv",
        "target_table": "reviews",
        "primary_key": ["review_id", "order_id"]
    },
    {
        "source_file": "olist_sellers_dataset.csv",
        "target_table": "sellers",
        "primary_key": "seller_id"
    },
    {
        "source_file": "product_category_name_translation.csv",
        "target_table": "category_translation",
        "primary_key": "product_category_name"
    }
]

# COMMAND ----------

def read_csv(spark, bucket_path, file_name):
    file_path = f"{bucket_path}/{file_name}"

    df = (
        spark.read.format("csv")\
            .option("header", "true")\
            .option("inferSchema", "true")\
            .option("multiline", "true")\
            .option("escape", '"')\
            .load(file_path)
    )
    return df


# COMMAND ----------

def validate_row_count(df, min_expected=1):
    row_count = df.count()

    if row_count < min_expected:
        raise Exception(f"Row count is {row_count} --- expected at least {min_expected}."
                        f"source file may be missing or truncated.")
        
        print(f"Row_count : {row_count}")
        return row_count
                        

# COMMAND ----------

def validate_duplicates(df, primary_key):
    duplicate_count = (
        df.groupBy(primary_key)
        .agg(count("*").alias("cnt"))
        .filter("cnt > 1")
        .count()
    )

    if duplicate_count > 0:
        raise Exception(f"{duplicate_count} duplicate records found on primary key '{primary_key}'")

    print(f"Duplicate records : {duplicate_count}")
    return duplicate_count


# COMMAND ----------

def validate_nulls(df):
    
    null_df = df.select(
        [
        sum(col(c).isNull().cast("int")).alias(c)
        for c in df.columns
        ]
    )
    display(null_df)

# COMMAND ----------

def add_metadata(df, source_file):
    return(
        df.withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("run_date", current_date())
        .withColumn("source_file", lit(source_file))
    )




# COMMAND ----------

def write_bronze(df, catalog, schema, table_name):
    (
        df.write.format("delta")
            .mode("overwrite")
            .option("mergeSchema", True)
            .saveAsTable(f"{catalog}.{schema}.{table_name}")
    )
    print(f"Successfully loaded {table_name}")

# COMMAND ----------

for dataset in datasets:

    print("*" * 60)
    print(f"Processing: {dataset['target_table']}")
    print("*" * 60)

    # Reaad CSV
    df = read_csv(spark, S3_BUCKET, dataset["source_file"])

    # Validation
    validate_row_count(df)
    validate_duplicates(df, dataset["primary_key"])
    validate_nulls(df)

    # Metadata
    df = add_metadata(df, dataset["source_file"])

    # Write Bronze
    write_bronze(df, CATALOG, SCHEMA, dataset["target_table"])

print("\n Bronze layer completed successfully")

    


# COMMAND ----------

