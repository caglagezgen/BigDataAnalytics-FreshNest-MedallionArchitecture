# Databricks notebook source
# MAGIC %md
# MAGIC ## Bronze to Silver: Data Cleaning and Transformation for Dimension Tables - FreshNest Company

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze to Silver (Dimension Layer)
# MAGIC  * Aim: Cleans and standardises conformed dimensions used by Gold analytics marts.
# MAGIC ### Step-by-step flow
# MAGIC  1. Read Bronze dimension tables.
# MAGIC  2. Standardise text and numeric fields.
# MAGIC  3. Remove invalid or duplicate records.
# MAGIC  4. Save trusted Silver dimensions.
# MAGIC  5. Build a date seed table used later in Gold date dimension.
# MAGIC

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql.types import StringType, IntegerType, DateType, TimestampType, FloatType

catalog_name = 'freshnest'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Products

# COMMAND ----------

#  Clean product identifiers and descriptive columns.
df_products_brz = spark.table(f"{catalog_name}.bronze.brz_products")

# COMMAND ----------

df_bronze = spark.table(f'{catalog_name}.bronze.brz_products')
df_bronze.show(10)

# COMMAND ----------

df_silver = df_bronze.withColumn("product_name", F.trim(F.col("product_name")))
df_silver.show(10)

# COMMAND ----------

# Step 1: Read raw products from Bronze.
df_products_slv = (
    df_products_brz
    .withColumn("product_id", F.trim(F.col("product_id")))
    .withColumn("product_name", F.initcap(F.trim(F.col("product_name"))))
    .withColumn("category", F.upper(F.trim(F.col("category"))))
    .withColumn("unit_cost", F.round(F.col("unit_cost"), 2))
    .withColumn("shelf_life_days", F.col("shelf_life_days").cast(IntegerType()))
    .withColumn(
        "shelf_life_days",
        F.when(F.col("shelf_life_days") < 0, None).otherwise(F.col("shelf_life_days"))
    )
    .filter(F.col("product_id").isNotNull())
)

# COMMAND ----------

# Step 1.2: Normalize formats (trim/case/casts) and drop invalid product ids.

# Drop duplicate products using most recently ingested row
# Step 1.3: Keep only the latest row per product_id to enforce uniqueness.
from pyspark.sql import Window

df_products_slv = (
    df_products_slv
    .withColumn(
        "_rn",
        F.row_number().over(
            Window.partitionBy("product_id").orderBy(
                F.col("ingest_timestamp").desc_nulls_last()
            )
        )
    )
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

df_products_slv.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog_name}.silver.slv_products")

# COMMAND ----------

# Step 1.4: Persist cleaned product dimension.
#### Locations: `brz_locations` -> `slv_locations`
#Step 2: Standardise and deduplicate location master data.


df_locations_brz = spark.table(f"{catalog_name}.bronze.brz_locations")

# Step 2.1: Read Bronze locations.

df_locations_slv = (
    df_locations_brz
    .withColumn("location_id", F.trim(F.col("location_id")))
    .withColumn("location_name", F.initcap(F.trim(F.col("location_name"))))
    .withColumn("location_type", F.upper(F.trim(F.col("location_type"))))
    .withColumn("region", F.initcap(F.trim(F.col("region"))))
    .withColumn("country", F.initcap(F.trim(F.col("country"))))
    .filter(F.col("location_id").isNotNull())
    .dropDuplicates(["location_id"])
)


# COMMAND ----------

# Step 2.2: Standardize text/casing and keep one row per location_id.

df_locations_slv.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog_name}.silver.slv_locations")

# COMMAND ----------

# Step 2.3: Persist trusted Silver locations.

# A lightweight date seed from all event timestamps; final date dimension is built in Gold.
# Step 3: Union event dates across operational sources.

df_sales_dates = spark.table(f"{catalog_name}.bronze.brz_sales_transactions") \
    .select(F.to_date("date").alias("event_date"))

df_inventory_dates = spark.table(f"{catalog_name}.bronze.brz_inventoryLevels") \
    .select(F.to_date("snapshot_date").alias("event_date"))

df_supplier_dates = spark.table(f"{catalog_name}.bronze.brz_supplier_performance") \
    .select(F.to_date("order_date").alias("event_date"))

df_logistics_dates = spark.table(f"{catalog_name}.bronze.brz_logistic_deliveries") \
    .select(F.to_date("dispatch_date").alias("event_date"))

df_calendar_seed = (
    df_sales_dates
    .unionByName(df_inventory_dates)
    .unionByName(df_supplier_dates)
    .unionByName(df_logistics_dates)
    .filter(F.col("event_date").isNotNull())
    .dropDuplicates(["event_date"])
)


# COMMAND ----------

# Step 3.1: Consolidate and deduplicate event dates for conformed date dimension generation.

df_calendar_seed.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog_name}.silver.slv_calendar_seed")

# COMMAND ----------

