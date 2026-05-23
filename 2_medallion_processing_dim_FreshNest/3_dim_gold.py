# Databricks notebook source
# MAGIC %md
# MAGIC ### Silver to Gold: Building BI Ready Tables

# COMMAND ----------

# MAGIC %md
# MAGIC # FreshNest - Silver to Gold (Dimension Layer)
# MAGIC ## Step-by-step flow
# MAGIC  1. Build `gld_dim_products` for product/category analytics.
# MAGIC  2. Build `gld_dim_locations` for region/store analysis.
# MAGIC  3. Build `gld_dim_date` for time-series grouping and dashboard filters.

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql.types import StringType, IntegerType, DateType, TimestampType, FloatType
from pyspark.sql import Row

# COMMAND ----------

catalog_name = "freshnest"

# COMMAND ----------


df_products_slv = spark.table(f"{catalog_name}.silver.slv_products")

# COMMAND ----------

# Step 1.1: Load trusted Silver products.

df_dim_products = (
    df_products_slv
    .select(
        "product_id",
        "product_name",
        "category",
        "unit_cost",
        "shelf_life_days",
        "file_name",
        "ingest_timestamp"
    )
    .withColumn("is_perishable", F.when(F.col("shelf_life_days") <= 30, F.lit(1)).otherwise(F.lit(0)))
)

# COMMAND ----------

# Step 1.2: Add perishable indicator to support waste/efficiency analysis.

df_dim_products.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog_name}.gold.gld_dim_products")

# COMMAND ----------


# Step 1.3: Persist Gold product dimension.

 # Gold Location Dimension
 # Step 2: Publish location hierarchy used by regional risk and trend views.

df_locations_slv = spark.table(f"{catalog_name}.silver.slv_locations")

# COMMAND ----------

# Step 2.1: Load trusted Silver locations.
df_dim_locations = (
    df_locations_slv
    .select(
        "location_id",
        "location_name",
        "location_type",
        "region",
        "country",
        "_ingested_at",
        "_source_file"
    )
)

df_dim_locations.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog_name}.gold.gld_dim_locations")


# COMMAND ----------

# Step 2.2: Persist Gold location dimension.

# Gold Date Dimension
# Step 3: Build a conformed date table for all time-based aggregations.

df_calendar_seed = spark.table(f"{catalog_name}.silver.slv_calendar_seed")

# COMMAND ----------

# Step 3.1: Load consolidated event dates.

df_dim_date = (
    df_calendar_seed
    .withColumn("date_id", F.date_format(F.col("event_date"), "yyyyMMdd").cast("int"))
    .withColumn("year", F.year("event_date"))
    .withColumn("quarter", F.concat(F.lit("Q"), F.quarter("event_date")))
    .withColumn("month", F.month("event_date"))
    .withColumn("month_name", F.date_format("event_date", "MMMM"))
    .withColumn("week_of_year", F.weekofyear("event_date"))
    .withColumn("day_of_month", F.dayofmonth("event_date"))
    .withColumn("day_name", F.date_format("event_date", "EEEE"))
    .withColumn("is_weekend", F.when(F.col("day_name").isin("Saturday", "Sunday"), 1).otherwise(0))
    .withColumn("is_month_start", F.when(F.dayofmonth("event_date") == 1, 1).otherwise(0))
    .withColumn("is_month_end", F.when(F.col("event_date") == F.last_day("event_date"), 1).otherwise(0))
    .withColumnRenamed("event_date", "date")
)

# COMMAND ----------

# Step 3.2: Generate reporting attributes (year/quarter/month/week/weekend flags).

df_dim_date.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("year", "month") \
    .saveAsTable(f"{catalog_name}.gold.gld_dim_date")

# Step 3.3: Persist partitioned Gold date dimension.

# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------

