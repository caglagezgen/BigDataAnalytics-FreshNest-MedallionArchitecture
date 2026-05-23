# Databricks notebook source
# MAGIC %md
# MAGIC ## Bronze to Silver: Data Cleansing and Transformation
# MAGIC
# MAGIC Applies cleaning, standardisation, quality checks and derived columns for analytics-ready facts.
# MAGIC ##  Step-by-step flow
# MAGIC
# MAGIC  1. Clean and standardise sales transactions.
# MAGIC  2. Clean inventory snapshots and enforce valid stock values.
# MAGIC  3. Derive supplier delay/lead-time metrics from expected vs actual delivery dates.
# MAGIC  4. Validate logistics timestamps and delivery duration variance.
# MAGIC  5. Persist partitioned Silver fact tables for Gold analytics.
# MAGIC
# MAGIC  Shared catalog variable used by all Silver writes.

# COMMAND ----------

from pyspark.sql.types import StringType, IntegerType, DateType, BooleanType
import pyspark.sql.functions as F

# COMMAND ----------

catalog_name = "freshnest"

# COMMAND ----------

df_sales_brz = spark.table(f"{catalog_name}.bronze.brz_sales_transactions")
df = df_sales_brz
display(df.limit(5))

# COMMAND ----------

display(df.printSchema())

# COMMAND ----------

# Step 1.1: Load Bronze sales data.

df_sales_slv = (
    df_sales_brz
    .withColumn("transaction_id", F.trim(F.col("transaction_id")))
    .withColumn("product_id", F.trim(F.col("product_id")))
    .withColumn("store_id", F.trim(F.col("store_id")))
    .withColumn("transaction_date", F.to_date("date", "dd/MM/yyyy HH:mm"))
    .withColumn("quantity_sold_clean", F.coalesce(F.col("quantity_sold"), F.lit(0)))
    .withColumn("unit_price_clean", F.round(F.coalesce(F.col("unit_price"), F.lit(0.0)), 2))
    .withColumn("promotion_flag", F.when(F.col("promotion_flag").isin(0, 1), F.col("promotion_flag")).otherwise(F.lit(0)))
    .withColumn("is_return", F.when(F.col("quantity_sold_clean") < 0, 1).otherwise(0))
    .withColumn("quantity_sold_clean", F.abs(F.col("quantity_sold_clean")))
    .withColumn("is_future_date", F.when(F.col("transaction_date") > F.current_date(), 1).otherwise(0))
    .filter(
        F.col("transaction_id").isNotNull() &
        (F.length(F.col("transaction_id")) > 0) &
        F.col("product_id").isNotNull() &
        (F.length(F.col("product_id")) > 0) &
        F.col("store_id").isNotNull() &
        (F.length(F.col("store_id")) > 0) &
        F.col("transaction_date").isNotNull()
    )
    .dropDuplicates(["transaction_id"])
)

# COMMAND ----------

# Step 1.2: Standardise fields, handle nulls/returns/future-date flags, and deduplicate by transaction_id.

df_sales_slv.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("transaction_date") \
    .saveAsTable(f"{catalog_name}.silver.slv_fct_sales_transactions")

# COMMAND ----------

# Step 1.3: Persist partitioned Silver sales fact.
## Inventory Levels: `brz_inventoryLevels` -> `slv_fct_inventory_levels`
# Step 2: Build trusted inventory fact records.

df_inventory_brz = spark.table(f"{catalog_name}.bronze.brz_inventoryLevels")

# COMMAND ----------

# Step 2.1: Load Bronze inventory snapshots.

df_inventory_slv = (
    df_inventory_brz
    .withColumn("snapshot_date", F.to_date("snapshot_date"))
    .withColumn("product_id", F.trim(F.col("product_id")))
    .withColumn("location_id", F.trim(F.col("location_id")))
    .withColumn("stock_on_hand", F.coalesce(F.col("stock_on_hand"), F.lit(0)))
    .withColumn("reorder_point", F.coalesce(F.col("reorder_point"), F.lit(0)))
    .withColumn("safety_stock", F.coalesce(F.col("safety_stock"), F.lit(0)))
    .withColumn("stock_negative_flag", F.when(F.col("stock_on_hand") < 0, 1).otherwise(0))
    .withColumn("stock_on_hand_clean", F.when(F.col("stock_on_hand") < 0, 0).otherwise(F.col("stock_on_hand")))
    .filter(
        (F.col("snapshot_date").isNotNull()) &
        (F.col("product_id").isNotNull()) &
        (F.length(F.col("product_id")) > 0) &
        (F.col("location_id").isNotNull()) &
        (F.length(F.col("location_id")) > 0)
    )
    .dropDuplicates(["snapshot_date", "product_id", "location_id"])
)


# COMMAND ----------


# Step 2.2: Handle nulls, clean negative stock, and deduplicate by snapshot-product-location.

df_inventory_slv.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("snapshot_date") \
    .saveAsTable(f"{catalog_name}.silver.slv_fct_inventory_levels")


# COMMAND ----------

# Step 2.3: Persist partitioned Silver inventory fact.

# Supplier Performance: `brz_supplier_performance` -> `slv_fct_supplier_performance`
# Step 3: Build supplier operational quality dataset.
df_supplier_brz = spark.table(f"{catalog_name}.bronze.brz_supplier_performance")

# COMMAND ----------

# Step 3.1: Load Bronze supplier delivery records.

df_supplier_slv = (
    df_supplier_brz
    .withColumn("supplier_id", F.trim(F.col("supplier_id")))
    .withColumn("product_id", F.trim(F.col("product_id")))
    .withColumn("order_date", F.to_date("order_date"))
    .withColumn("expected_delivery_date", F.to_date("expected_delivery_date"))
    .withColumn("actual_delivery_date", F.to_date("actual_delivery_date"))
    .withColumn("units_ordered", F.coalesce(F.col("units_ordered"), F.lit(0)))
    .withColumn("units_received", F.coalesce(F.col("units_received"), F.lit(0)))
    .withColumn("defect_rate", F.coalesce(F.col("defect_rate"), F.lit(0.0)))
    .withColumn(
        "delivery_status",
        F.when(F.col("actual_delivery_date").isNull(), F.lit("PENDING"))
         .when(F.col("actual_delivery_date") < F.col("expected_delivery_date"), F.lit("EARLY"))
         .when(F.col("actual_delivery_date") == F.col("expected_delivery_date"), F.lit("ON_TIME"))
         .otherwise(F.lit("LATE"))
    )
    .withColumn(
        "delay_days",
        F.when(F.col("actual_delivery_date").isNull(), None)
         .otherwise(F.datediff(F.col("actual_delivery_date"), F.col("expected_delivery_date")))
    )
    .withColumn(
        "lead_time_days",
        F.when(F.col("actual_delivery_date").isNull() | F.col("order_date").isNull(), None)
         .otherwise(F.datediff(F.col("actual_delivery_date"), F.col("order_date")))
    )
    .withColumn("over_delivery_flag", F.when(F.col("units_received") > F.col("units_ordered"), 1).otherwise(0))
    .filter(
        F.col("supplier_id").isNotNull() &
        (F.length(F.col("supplier_id")) > 0) &
        F.col("product_id").isNotNull() &
        (F.length(F.col("product_id")) > 0)
    )
)


# COMMAND ----------

# Step 3.2: Derive `delivery_status`, `delay_days`, `lead_time_days`, and `over_delivery_flag`.

df_supplier_slv.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("order_date") \
    .saveAsTable(f"{catalog_name}.silver.slv_fct_supplier_performance")

# Step 3.3: Persist partitioned Silver supplier fact.
# Logistics Deliveries: `brz_logistic_deliveries` -> `slv_fct_logistics_deliveries`
# Step 4: Build logistics quality/efficiency fact dataset.

df_logistics_brz = spark.table(f"{catalog_name}.bronze.brz_logistic_deliveries")

# COMMAND ----------

# Step 4.1: Load Bronze logistics shipment events.

df_logistics_slv = (
    df_logistics_brz
    .withColumn("shipment_id", F.trim(F.col("shipment_id")))
    .withColumn("supplier_id", F.trim(F.col("supplier_id")))
    .withColumn("origin_location", F.trim(F.col("origin_location")))
    .withColumn("destination_location", F.trim(F.col("destination_location")))
    .withColumn("dispatch_date", F.to_timestamp("dispatch_date"))
    .withColumn("arrival_date", F.to_timestamp("arrival_date"))
    .withColumn("planned_duration_hours", F.coalesce(F.col("planned_duration_hours"), F.lit(0)))
    .withColumn("actual_duration_hours", F.coalesce(F.col("actual_duration_hours"), F.lit(0)))
    .withColumn("transport_cost", F.round(F.coalesce(F.col("transport_cost"), F.lit(0.0)), 2))
    .withColumn(
        "invalid_time_flag",
        F.when(F.col("arrival_date") < F.col("dispatch_date"), 1).otherwise(0)
    )
    .withColumn(
        "duration_variance_hours",
        F.col("actual_duration_hours") - F.col("planned_duration_hours")
    )
    .withColumn("dispatch_dt", F.to_date(F.col("dispatch_date")))
    .filter(F.col("shipment_id").isNotNull() & (F.length(F.col("shipment_id")) > 0))
)


# COMMAND ----------

# Step 4.2: Detect impossible timestamps and compute planned-vs-actual duration variance.

df_logistics_slv.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("dispatch_dt") \
    .saveAsTable(f"{catalog_name}.silver.slv_fct_logistics_deliveries")
