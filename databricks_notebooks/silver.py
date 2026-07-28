# Databricks notebook source
from pyspark.sql.functions import *
from delta.tables import DeltaTable
from pyspark.sql.window import *

# COMMAND ----------

CATALOG = "retailhub"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"

# COMMAND ----------

spark.sql(f""" 
          CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SILVER_SCHEMA}
          """)

# COMMAND ----------

datasets = [
    {
        "source_table": "orders",
        "target_table": "orders",
        "merge_keys": ["order_id"]
    },
    {
        "source_table": "customers",
        "target_table": "customers",
        "merge_keys": ["customer_id"]
    },
    {
        "source_table": "products",
        "target_table": "products",
        "merge_keys": ["product_id"]
    },
    {
        "source_table": "order_items",
        "target_table": "order_items",
        "merge_keys": ["order_id", "order_item_id"]
    },
    {
        "source_table": "payments",
        "target_table": "payments",
        "merge_keys": ["order_id", "payment_sequential"]
    },
    {
        "source_table": "reviews",
        "target_table": "reviews",
        "merge_keys": ["review_id", "order_id"]
    },
    {
        "source_table": "sellers",
        "target_table": "sellers",
        "merge_keys": ["seller_id"]
    },
    {
        "source_table": "category_translation",
        "target_table": "category_translation",
        "merge_keys": ["product_category_name"]
    }
]

# COMMAND ----------

def read_bronze_table(spark, catalog, bronze_schema, table_name):

    full_table_name = f"{catalog}.{bronze_schema}.{table_name}"

    df = spark.table(full_table_name)

    latest_run_date = df.agg(max("run_date")).collect()[0][0]
    return df.filter(col("run_date") == latest_run_date)



# COMMAND ----------

def remove_duplicates(df):
    
    return df.dropDuplicates()

# COMMAND ----------

def clean_string_columns(df, columns):

    for column in columns:
        df = df.withColumn(column, initcap(trim(column)))
    
    return df

# COMMAND ----------

def standardize_order_status(df):
    return df.withColumn(
        "order_status", upper(trim(col("order_status")))
        )

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, col

def write_silver(df, catalog, schema, table_name, merge_keys):

    full_table_name = f"{catalog}.{schema}.{table_name}"

    # Remove duplicate records based on the merge key.
    # If multiple records have the same key, keep the latest one.
    window_spec = Window.partitionBy(*merge_keys).orderBy(
        col("ingestion_timestamp").desc()
    )

    df = (
        df.withColumn("row_num", row_number().over(window_spec))
          .filter(col("row_num") == 1)
          .drop("row_num")
    )

    # First load - create the table
    if not spark.catalog.tableExists(full_table_name):

        df.write.format("delta").saveAsTable(full_table_name)

        print(f"Created Silver table : {table_name}")
        return

    # Incremental load - merge new data into existing table
    target_table = DeltaTable.forName(spark, full_table_name)

    merge_condition = " AND ".join(
        [f"target.{key} = source.{key}" for key in merge_keys]
    )

    (
        target_table.alias("target")
        .merge(
            df.alias("source"),
            merge_condition
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    print(f"Updated Silver table : {table_name}")
    

# COMMAND ----------

def clean_products(df):
    return df.fillna({"product_category_name": "unknown"})

def clean_order_items(df):
    return df.filter(col("price") > 0)

def clean_payments(df):
    return df.filter(col("payment_value") >= 0)

def clean_reviews(df):
    return df.filter(col("order_id").isNotNull() & col("review_score").between(1, 5))

def clean_sellers(df):
    return df.withColumn("seller_city", initcap(trim(col("seller_city")))) \
              .withColumn("seller_state", upper(trim(col("seller_state"))))



# COMMAND ----------

def transform_data(table_name, df):

    #Remove duplicates
    df = remove_duplicates(df)

    #Order transformations
    if table_name == "orders":
        df = standardize_order_status(df)

    #Customer transformations
    elif table_name == "customers":
        df = clean_string_columns(df, ["customer_city"])

    elif table_name == "products":
        df = clean_products(df)

    elif table_name == "order_items":
        df = clean_order_items(df)

    elif table_name == "payments":
        df = clean_payments(df)

    elif table_name == "reviews":
        df = clean_reviews(df)

    elif table_name == "sellers":
        df = clean_sellers(df)

    return df

# COMMAND ----------

for dataset in datasets:

    print("=" * 60)
    print(f"Processing Silver: {dataset['target_table']}")
    print("=" * 60)

    # Read bronze
    df = read_bronze_table(spark, CATALOG, BRONZE_SCHEMA, dataset["target_table"])

    # Apply transformations
    df = transform_data(dataset["target_table"], df)

    # Write Silver (merge/upsert)
    write_silver(df, CATALOG, SILVER_SCHEMA, dataset["target_table"], dataset["merge_keys"])

print("\n Silver layer complted successfully")

# COMMAND ----------

