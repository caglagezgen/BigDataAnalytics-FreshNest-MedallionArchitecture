# Databricks notebook source
# MAGIC %md
# MAGIC ### Ingest Fact Data into Bronze Layer

# COMMAND ----------

# MAGIC %md
# MAGIC  - **Aim:** Ingests raw operational fact datasets into governed Delta Bronze tables.
# MAGIC
# MAGIC ##  Step-by-step flow
# MAGIC  1. Define explicit schema for each raw fact source.
# MAGIC  2. Load raw CSV files from the governed volume path.
# MAGIC  3. Add ingestion metadata for lineage.
# MAGIC  4. Persist each source as a Bronze Delta table.

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, FloatType, TimestampType
)
import pyspark.sql.functions as F

# COMMAND ----------

catalog_name = "freshnest"

# COMMAND ----------

# Load data using the schema defined
raw_root = "/Volumes/workspace/default/freshnest_dataset/"

# COMMAND ----------

 # Sales Transactions
 # Step 1:Ingest sales transaction source to Bronze.

sales_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("date", StringType(), True),
    StructField("product_id", StringType(), False),
    StructField("store_id", StringType(), False),
    StructField("quantity_sold", IntegerType(), True),
    StructField("unit_price", FloatType(), True),
    StructField("promotion_flag", IntegerType(), True)
])

df_sales_brz = (
    spark.read.option("header", "true")
    .option("delimiter", ",")
    .schema(sales_schema)
    .csv(f"{raw_root}/sales_transactions.csv")
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
)

# COMMAND ----------

# Step 1.1: Read raw sales + metadata for audit trail.

df_sales_brz.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog_name}.bronze.brz_sales_transactions")

# COMMAND ----------

# Step 1.2: Persist Bronze sales fact table.

### Inventory Levels
# Step 2:Ingest inventory snapshots to Bronze.

inventory_schema = StructType([
    StructField("snapshot_date", TimestampType(), False),
    StructField("product_id", StringType(), False),
    StructField("location_id", StringType(), False),
    StructField("location_type", StringType(), True),
    StructField("stock_on_hand", FloatType(), True),
    StructField("reorder_point", IntegerType(), True),
    StructField("safety_stock", IntegerType(), True)
])

df_inventory_brz = (
    spark.read.option("header", "true")
    .option("delimiter", ",")
    .schema(inventory_schema)
    .csv(f"{raw_root}/inventory_levels.csv")
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
)

# COMMAND ----------

# Step 2.1: Read raw inventory levels + metadata.

df_inventory_brz.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog_name}.bronze.brz_inventoryLevels")



# COMMAND ----------


 # Step 2.2: Persist Bronze inventory fact table.
 # Supplier Performance
 # Step 3: Ingest supplier order/delivery records to Bronze.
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

df_supplier_brz = (
    spark.read.option("header", "true")
    .option("delimiter", ",")
    .schema(supplier_schema)
    .csv(f"{raw_root}/supplier_performance.csv")
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
)

# COMMAND ----------

# Step 3.1: Read supplier performance raw records.

df_supplier_brz.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog_name}.bronze.brz_supplier_performance")


# COMMAND ----------

# Step 3.2: Persist Bronze supplier fact table.
# Logistics Deliveries
# Step 4: Ingest logistics shipment events to Bronze.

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

df_logistics_brz = (
    spark.read.option("header", "true")
    .option("delimiter", ",")
    .schema(logistics_schema)
    .csv(f"{raw_root}/logistics_deliveries.csv")
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
)



# COMMAND ----------

# Step 4.1: Read logistics raw records.

df_logistics_brz.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog_name}.bronze.brz_logistic_deliveries")

# Step 4.2: Persist Bronze logistics fact table.