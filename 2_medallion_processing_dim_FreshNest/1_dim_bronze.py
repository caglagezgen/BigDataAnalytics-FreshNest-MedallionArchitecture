# Databricks notebook source
# MAGIC %md
# MAGIC ## Ingest Dimension Data into Bronze Layer - FreshNest Company

# COMMAND ----------

# MAGIC %md
# MAGIC  - **Aim:**  Load raw FreshNest source files into Bronze Delta tables with minimal transformation.
# MAGIC ### Step-by-step flow
# MAGIC 1. Define schema for each source dataset.
# MAGIC 2. Read raw CSV from Unity Catalog Volume.
# MAGIC 3. Add ingestion metadata (`_source_file`, `_ingested_at`/`ingest_timestamp`).
# MAGIC 4. Persist raw data to Bronze Delta tables.

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType, TimestampType, FloatType
import pyspark.sql.functions as F

# COMMAND ----------

catalog_name = 'freshnest'

# COMMAND ----------

# MAGIC %md
# MAGIC ### Inventory Levels

# COMMAND ----------

# Define schema for the data file
inventoryLevels_schema = StructType([
    StructField("snapshot_date", TimestampType(), False),
    StructField("product_id", StringType(), False),
    StructField("location_id", StringType(), False),
    StructField("location_type", StringType(), True),
    StructField("stock_on_hand", IntegerType(), True),
    StructField("reorder_point", IntegerType(), True),
    StructField("safety_stock", IntegerType(), True),
   
])

# COMMAND ----------

raw_data_path = "/Volumes/workspace/default/freshnest_dataset/inventory_levels.csv"

# read CSV using explicit schema for stable typing.
df = spark.read.option('header', "true").option("delimeter", ",").schema(inventoryLevels_schema).csv(raw_data_path)

# add metadata columns
# add operational metadata for lineage and traceability.
df = df.withColumn("_source_file", F.col("_metadata.file_path")) \
       .withColumn("ingested_at", F.current_timestamp())

display(df.limit(5))       

# COMMAND ----------

df.write.format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .saveAsTable(f"{catalog_name}.bronze.brz_inventoryLevels")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Locations

# COMMAND ----------

locations_schema = StructType([
    StructField("location_id", StringType(), False),
    StructField("location_name", StringType(), True),
    StructField("location_type", StringType(), True),
    StructField("region", StringType(), True),
    StructField("country", StringType(), True),
])

# Load data using the schema defined
raw_data_path = '/Volumes/workspace/default/freshnest_dataset/locations.csv'

df_raw = spark.read.option("header", "true") \
    .option("delimiter", ",") \
    .schema(locations_schema) \
    .csv(raw_data_path)

df_raw = df_raw.withColumn("_ingested_at", F.current_timestamp()) \
    .withColumn("_source_file", F.lit(raw_data_path))

df_raw.write.format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .saveAsTable(f"{catalog_name}.bronze.brz_locations")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Products

# COMMAND ----------

products_schema = StructType([
    StructField("product_id", StringType(), False),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("unit_cost", FloatType(), True),
    StructField("shelf_life_days", IntegerType(), True),
    StructField("file_name", StringType(), False),
    StructField("ingest_timestamp", TimestampType(), False)

])

# Load data using the schema defined
raw_data_path = "/Volumes/workspace/default/freshnest_dataset/products.csv"

df = spark.read.option("header", "true").option("delimiter", ",").schema(products_schema).csv(raw_data_path) \
    .withColumn("file_name", F.col("_metadata.file_path")) \
    .withColumn("ingest_timestamp", F.current_timestamp())

# Write raw data to the Bronze layer (catalog: ecommerce, schema: bronze, table: brz_products)
df.write.format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .saveAsTable(f"{catalog_name}.bronze.brz_products")    

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logistics Deliveries

# COMMAND ----------

logistic_deliveries_schema = StructType([
    StructField("shipment_id", StringType(), False),
    StructField("supplier_id", StringType(), False),
    StructField("origin_location", StringType(), False),
    StructField("destination_location", StringType(), False),
    StructField("dispatch_date", TimestampType(), True),
    StructField("arrival_date", TimestampType(), True),
    StructField("planned_duration_hours", IntegerType(), True),
    StructField("actual_duration_hours", IntegerType(), True),
    StructField("transport_cost", FloatType(), True)
])

# Load data using the schema defined
raw_data_path ="/Volumes/workspace/default/freshnest_dataset/logistics_deliveries.csv"

df_raw = spark.read.option("header", "true").option("delimiter", ",").schema(logistic_deliveries_schema).csv(raw_data_path) \
    .withColumn("file_name", F.col("_metadata.file_path")) \
    .withColumn("ingest_timestamp", F.current_timestamp())

# Write raw data to the Bronze layer (catalog: freshnest, schema: bronze, table: brz_logistic_deliveries)
df_raw.write.format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .saveAsTable(f"{catalog_name}.bronze.brz_logistic_deliveries")      

# COMMAND ----------

# MAGIC %md
# MAGIC ### Sales Transactions

# COMMAND ----------


# Define schema for the data file
sales_transactions_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("date", StringType(), True),
    StructField("product_id", StringType(), False),
    StructField("store_id", StringType(), False),
    StructField("quantity_sold",  IntegerType(), False),
    StructField("unit_price",  FloatType(), False),
    StructField("promotion_flag", IntegerType(), False)

])

# Load data using the schema defined
raw_data_path = "/Volumes/workspace/default/freshnest_dataset/sales_transactions.csv"

df_raw = spark.read.option("header", "true").option("delimiter", ",").schema(sales_transactions_schema).csv(raw_data_path)

# Add metadata columns
df_raw = df_raw.withColumn("_ingested_at", F.current_timestamp()) \
               .withColumn("_source_file", F.col("_metadata.file_path"))


# Write raw data to the Bronze layer (catalog: ecommerce, schema: bronze, table: brz_calendar) 
df_raw.write.format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .saveAsTable(f"{catalog_name}.bronze.brz_sales_transactions")               


# COMMAND ----------

# MAGIC %md
# MAGIC ### Supplier Performance

# COMMAND ----------

# Define schema for the data file
supplier_performance_schema = StructType([
    StructField("supplier_id", StringType(), False),
    StructField("product_id", StringType(), False),
    StructField("order_date", TimestampType(), True),
    StructField("expected_delivery_date", TimestampType(), False),
    StructField("actual_delivery_date",  TimestampType(), False),
    StructField("units_ordered",  IntegerType(), False),
    StructField("units_received", IntegerType(), False),
    StructField("defect_rate", FloatType(), False)

])

# Load data using the schema defined
raw_data_path = '/Volumes/workspace/default/freshnest_dataset/supplier_performance.csv'

df_raw = spark.read.option("header", "true").option("delimiter", ",").schema(supplier_performance_schema).csv(raw_data_path)

# Add metadata columns
df_raw = df_raw.withColumn("_ingested_at", F.current_timestamp()) \
               .withColumn("_source_file", F.col("_metadata.file_path"))


# Write raw data to the Bronze layer (catalog: ecommerce, schema: bronze, table: brz_calendar) 
df_raw.write.format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .saveAsTable(f"{catalog_name}.bronze.brz_supplier_performance")        