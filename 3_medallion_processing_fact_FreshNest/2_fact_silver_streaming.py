# Databricks notebook source
# MAGIC %md
# MAGIC ## FreshNest - Silver Streaming Transformations (Fact Layer)
# MAGIC
# MAGIC ### Purpose
# MAGIC Read Bronze streams, apply quality/business rules, and upsert into Silver Delta tables.
# MAGIC
# MAGIC ### Why this notebook
# MAGIC - Keeps Silver idempotent with `foreachBatch` + `MERGE`.
# MAGIC - Preserves assignment cleaning logic while enabling continuous ingestion.
# MAGIC
# MAGIC ### Step-by-step flow
# MAGIC 1. Load Bronze streams.
# MAGIC 2. Apply cleaning/standardisation rules per domain.
# MAGIC 3. Upsert into Silver tables by business keys.
# MAGIC 4. Checkpoint each stream independently.

# COMMAND ----------

import pyspark.sql.functions as F
from delta.tables import DeltaTable

catalog_name = "freshnest"
checkpoint_root = "/Volumes/workspace/default/freshnest_checkpoints"

# Step 1: Shared runtime configuration.

# COMMAND ----------

def merge_to_silver(batch_df, target_table: str, key_columns: list[str]):
    """
    Generic helper for idempotent Silver writes.
    - First run: create table.
    - Next runs: merge by business key.
    """

    if batch_df.isEmpty():
        return

    cleaned_df = batch_df.dropDuplicates(key_columns)

    if not spark.catalog.tableExists(target_table):
        cleaned_df.write.format("delta").mode("overwrite").saveAsTable(target_table)
        return

    target = DeltaTable.forName(spark, target_table)
    merge_condition = " AND ".join([f"t.{k} = s.{k}" for k in key_columns])

    (
        target.alias("t")
        .merge(cleaned_df.alias("s"), merge_condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stream A: Sales -> `slv_fct_sales_transactions`
# MAGIC **Step 2A:** Clean sales quality issues and upsert by `transaction_id`.

# COMMAND ----------

sales_bronze_stream = spark.readStream.table(f"{catalog_name}.bronze.brz_sales_transactions")

sales_silver_stream = (
    sales_bronze_stream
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
)

q_sales_silver = (
    sales_silver_stream.writeStream
    .foreachBatch(lambda df, bid: merge_to_silver(
        df,
        f"{catalog_name}.silver.slv_fct_sales_transactions",
        ["transaction_id"],
    ))
    .option("checkpointLocation", f"{checkpoint_root}/silver/sales_transactions")
    .trigger(availableNow=True)
    .start()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stream B: Inventory -> `slv_fct_inventory_levels`
# MAGIC **Step 2B:** Clean inventory snapshots and upsert by `snapshot_date, product_id, location_id`.

# COMMAND ----------

inventory_bronze_stream = spark.readStream.table(f"{catalog_name}.bronze.brz_inventoryLevels")

inventory_silver_stream = (
    inventory_bronze_stream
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
)

q_inventory_silver = (
    inventory_silver_stream.writeStream
    .foreachBatch(lambda df, bid: merge_to_silver(
        df,
        f"{catalog_name}.silver.slv_fct_inventory_levels",
        ["snapshot_date", "product_id", "location_id"],
    ))
    .option("checkpointLocation", f"{checkpoint_root}/silver/inventory_levels")
    .trigger(availableNow=True)
    .start()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stream C: Supplier -> `slv_fct_supplier_performance`
# MAGIC **Step 2C:** Derive delay and reliability fields using expected vs actual dates.

# COMMAND ----------

supplier_bronze_stream = spark.readStream.table(f"{catalog_name}.bronze.brz_supplier_performance")

supplier_silver_stream = (
    supplier_bronze_stream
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

q_supplier_silver = (
    supplier_silver_stream.writeStream
    .foreachBatch(lambda df, bid: merge_to_silver(
        df,
        f"{catalog_name}.silver.slv_fct_supplier_performance",
        ["supplier_id", "product_id", "order_date", "expected_delivery_date"],
    ))
    .option("checkpointLocation", f"{checkpoint_root}/silver/supplier_performance")
    .trigger(availableNow=True)
    .start()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Stream D: Logistics -> `slv_fct_logistics_deliveries`
# MAGIC **Step 2D:** Validate timeline consistency and delivery variance by shipment.

# COMMAND ----------

logistics_bronze_stream = spark.readStream.table(f"{catalog_name}.bronze.brz_logistic_deliveries")

logistics_silver_stream = (
    logistics_bronze_stream
    .withColumn("shipment_id", F.trim(F.col("shipment_id")))
    .withColumn("supplier_id", F.trim(F.col("supplier_id")))
    .withColumn("origin_location", F.trim(F.col("origin_location")))
    .withColumn("destination_location", F.trim(F.col("destination_location")))
    .withColumn("dispatch_date", F.to_timestamp("dispatch_date"))
    .withColumn("arrival_date", F.to_timestamp("arrival_date"))
    .withColumn("planned_duration_hours", F.coalesce(F.col("planned_duration_hours"), F.lit(0)))
    .withColumn("actual_duration_hours", F.coalesce(F.col("actual_duration_hours"), F.lit(0)))
    .withColumn("transport_cost", F.round(F.coalesce(F.col("transport_cost"), F.lit(0.0)), 2))
    .withColumn("invalid_time_flag", F.when(F.col("arrival_date") < F.col("dispatch_date"), 1).otherwise(0))
    .withColumn("duration_variance_hours", F.col("actual_duration_hours") - F.col("planned_duration_hours"))
    .withColumn("dispatch_dt", F.to_date(F.col("dispatch_date")))
    .filter(F.col("shipment_id").isNotNull() & (F.length(F.col("shipment_id")) > 0))
)

q_logistics_silver = (
    logistics_silver_stream.writeStream
    .foreachBatch(lambda df, bid: merge_to_silver(
        df,
        f"{catalog_name}.silver.slv_fct_logistics_deliveries",
        ["shipment_id"],
    ))
    .option("checkpointLocation", f"{checkpoint_root}/silver/logistics_deliveries")
    .trigger(availableNow=True)
    .start()
)

# COMMAND ----------

# Step 3: Wait for all available micro-batches to complete.
q_sales_silver.awaitTermination()
q_inventory_silver.awaitTermination()
q_supplier_silver.awaitTermination()
q_logistics_silver.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Notes
# MAGIC - `foreachBatch` lets us keep complex business logic while still running in streaming mode.
# MAGIC - MERGE keys are chosen to prevent duplicates and support retry-safe upserts.