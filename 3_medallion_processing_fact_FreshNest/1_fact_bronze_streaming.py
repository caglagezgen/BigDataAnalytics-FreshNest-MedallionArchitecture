# Databricks notebook source
# MAGIC %md
# MAGIC ## FreshNest - Bronze Streaming Ingestion (Fact Layer)
# MAGIC
# MAGIC ### Purpose
# MAGIC Incrementally ingest raw fact files using Databricks Auto Loader into Bronze Delta tables.
# MAGIC
# MAGIC ### Why this notebook
# MAGIC - Supports near-real-time ingestion.
# MAGIC - Handles evolving schemas safely.
# MAGIC - Keeps ingestion traceable with metadata and checkpoints.
# MAGIC
# MAGIC ### Step-by-step flow
# MAGIC 1. Configure shared paths (source, schema, checkpoint).
# MAGIC 2. Define explicit schemas for each fact source.
# MAGIC 3. Start one Auto Loader stream per source table.
# MAGIC 4. Write to Bronze tables with independent checkpoints.

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, TimestampType
import pyspark.sql.functions as F

catalog_name = "freshnest"
raw_root = "/Volumes/workspace/default/freshnest_dataset"
schema_root = "/Volumes/workspace/default/freshnest_schemas"
checkpoint_root = "/Volumes/workspace/default/freshnest_checkpoints"

# Step 1: Shared configuration for all Bronze streams.

# COMMAND ----------

# Step 2: Define source schemas (stable typing and cleaner downstream transformations).
sales_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("date", StringType(), True),
    StructField("product_id", StringType(), False),
    StructField("store_id", StringType(), False),
    StructField("quantity_sold", IntegerType(), True),
    StructField("unit_price", FloatType(), True),
    StructField("promotion_flag", IntegerType(), True)
])

inventory_schema = StructType([
    StructField("snapshot_date", TimestampType(), False),
    StructField("product_id", StringType(), False),
    StructField("location_id", StringType(), False),
    StructField("location_type", StringType(), True),
    StructField("stock_on_hand", FloatType(), True),
    StructField("reorder_point", IntegerType(), True),
    StructField("safety_stock", IntegerType(), True)
])

supplier_schema = StructType([
    StructField("supplier_id", StringType(), False),
    StructField("product_id", StringType(), False),
    StructField("order_date", TimestampType(), True),
    StructField("expected_delivery_date", TimestampType(), True),
    StructField("actual_delivery_date", TimestampType(), True),
    StructField("units_ordered", IntegerType(), True),
    StructField("units_received", IntegerType(), True),
    StructField("defect_rate", FloatType(), True)
])

logistics_schema = StructType([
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

# COMMAND ----------

def start_bronze_autoloader_stream(
    source_path: str,
    schema: StructType,
    schema_subdir: str,
    checkpoint_subdir: str,
    target_table: str,
):
    """
    Step 3 helper: Starts one Auto Loader stream and writes to a Bronze Delta table.
    - schemaLocation stores inferred/evolved schema snapshots.
    - checkpointLocation stores stream progress for exactly-once semantics.
    """

    streaming_df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{schema_root}/{schema_subdir}")
        .option("header", "true")
        .schema(schema)
        .load(source_path)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )

    query = (
        streaming_df.writeStream
        .format("delta")
        .option("checkpointLocation", f"{checkpoint_root}/{checkpoint_subdir}")
        .outputMode("append")
        .trigger(availableNow=True)
        .toTable(target_table)
    )

    return query

# COMMAND ----------

# Step 4A: Start Bronze stream for Sales Transactions.
q_sales = start_bronze_autoloader_stream(
    source_path=f"{raw_root}/sales_transactions.csv",
    schema=sales_schema,
    schema_subdir="bronze/sales_transactions",
    checkpoint_subdir="bronze/sales_transactions",
    target_table=f"{catalog_name}.bronze.brz_sales_transactions",
)

# Step 4B: Start Bronze stream for Inventory Levels.
q_inventory = start_bronze_autoloader_stream(
    source_path=f"{raw_root}/inventory_levels.csv",
    schema=inventory_schema,
    schema_subdir="bronze/inventory_levels",
    checkpoint_subdir="bronze/inventory_levels",
    target_table=f"{catalog_name}.bronze.brz_inventoryLevels",
)

# Step 4C: Start Bronze stream for Supplier Performance.
q_supplier = start_bronze_autoloader_stream(
    source_path=f"{raw_root}/supplier_performance.csv",
    schema=supplier_schema,
    schema_subdir="bronze/supplier_performance",
    checkpoint_subdir="bronze/supplier_performance",
    target_table=f"{catalog_name}.bronze.brz_supplier_performance",
)

# Step 4D: Start Bronze stream for Logistics Deliveries.
q_logistics = start_bronze_autoloader_stream(
    source_path=f"{raw_root}/logistics_deliveries.csv",
    schema=logistics_schema,
    schema_subdir="bronze/logistics_deliveries",
    checkpoint_subdir="bronze/logistics_deliveries",
    target_table=f"{catalog_name}.bronze.brz_logistic_deliveries",
)

# Wait for all available files to be processed.
q_sales.awaitTermination()
q_inventory.awaitTermination()
q_supplier.awaitTermination()
q_logistics.awaitTermination()