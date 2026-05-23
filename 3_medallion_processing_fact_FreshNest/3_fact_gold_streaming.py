# Databricks notebook source
# MAGIC %md
# MAGIC ## FreshNest - Gold Streaming / Micro-Batch Analytics
# MAGIC
# MAGIC ### Purpose
# MAGIC Produce near-real-time Gold marts aligned to Q1-Q4 using Silver as trusted input.
# MAGIC
# MAGIC ### Why hybrid streaming
# MAGIC - Q1/Q2 benefit most from frequent updates (demand + stockout risk).
# MAGIC - Q3/Q4 are operationally stable and can run in micro-batch on a schedule.
# MAGIC
# MAGIC ### Step-by-step flow
# MAGIC 1. Trigger Q1/Q2 recomputation from Silver changes (streaming trigger).
# MAGIC 2. Rebuild Q1 and Q2 marts in each batch function.
# MAGIC 3. Run Q3 and Q4 as periodic micro-batch functions.
# MAGIC 4. Persist Gold tables for dashboard consumption.

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql.window import Window

catalog_name = "freshnest"
checkpoint_root = "/Volumes/workspace/default/freshnest_checkpoints"

# Step 0: Shared config and imports.

# COMMAND ----------

def build_q1_q2_marts(batch_df, batch_id):
    """
    Step 1-2: Recompute Q1 and Q2 marts when new Silver sales micro-batches arrive.
    This is simple and robust for assignment-scale implementation.
    """

    sales_slv = spark.table(f"{catalog_name}.silver.slv_fct_sales_transactions")
    inventory_slv = spark.table(f"{catalog_name}.silver.slv_fct_inventory_levels")
    products_dim = spark.table(f"{catalog_name}.gold.gld_dim_products")
    locations_dim = spark.table(f"{catalog_name}.gold.gld_dim_locations")

    # -----------------------------
    # Q1: Demand Patterns + Features
    # -----------------------------
    demand_daily = (
        sales_slv
        .groupBy("transaction_date", "product_id", "store_id")
        .agg(
            F.sum("quantity_sold_clean").alias("daily_units_sold"),
            F.avg("unit_price_clean").alias("avg_unit_price"),
            F.max("promotion_flag").alias("promo_flag"),
        )
    )

    w_daily = Window.partitionBy("product_id", "store_id").orderBy("transaction_date")
    w_7d = Window.partitionBy("product_id", "store_id").orderBy("transaction_date").rowsBetween(-6, 0)

    q1_features = (
        demand_daily
        .join(
            locations_dim.select(
                F.col("location_id").alias("store_id"),
                "location_type",
                "region",
                "country",
            ),
            on="store_id",
            how="left",
        )
        .join(products_dim.select("product_id", "category"), on="product_id", how="left")
        .withColumn("demand_lag_1", F.lag("daily_units_sold", 1).over(w_daily))
        .withColumn("demand_lag_7", F.lag("daily_units_sold", 7).over(w_daily))
        .withColumn("rolling_7d_avg", F.avg("daily_units_sold").over(w_7d))
        .withColumn("rolling_7d_volatility", F.stddev_samp("daily_units_sold").over(w_7d))
        .withColumn("year", F.year("transaction_date"))
        .withColumn("month", F.month("transaction_date"))
    )

    (
        q1_features.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("year", "month")
        .saveAsTable(f"{catalog_name}.gold.gld_q1_demand_features")
    )

    # -----------------------------
    # Q1 Evaluation: MAE / RMSE
    # -----------------------------
    q1_eval = (
        q1_features
        .agg(
            F.count(F.when(F.col("demand_lag_1").isNotNull(), 1)).alias("n_obs_lag_1"),
            F.count(F.when(F.col("demand_lag_7").isNotNull(), 1)).alias("n_obs_lag_7"),
            F.avg(F.when(F.col("demand_lag_1").isNotNull(), F.abs(F.col("daily_units_sold") - F.col("demand_lag_1")))).alias("mae_lag_1"),
            F.sqrt(F.avg(F.when(F.col("demand_lag_1").isNotNull(), F.pow(F.col("daily_units_sold") - F.col("demand_lag_1"), 2)))).alias("rmse_lag_1"),
            F.avg(F.when(F.col("demand_lag_7").isNotNull(), F.abs(F.col("daily_units_sold") - F.col("demand_lag_7")))).alias("mae_lag_7"),
            F.sqrt(F.avg(F.when(F.col("demand_lag_7").isNotNull(), F.pow(F.col("daily_units_sold") - F.col("demand_lag_7"), 2)))).alias("rmse_lag_7")
        )
        .withColumn("evaluation_scope", F.lit("global"))
        .withColumn("evaluated_at", F.current_timestamp())
    )

    (
        q1_eval.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{catalog_name}.gold.gld_q1_forecast_eval")
    )

    # -----------------------------
    # Q2: Stockout Risk
    # -----------------------------
    inventory_daily = (
        inventory_slv
        .select(
            F.col("snapshot_date").alias("inventory_date"),
            "product_id",
            "location_id",
            "stock_on_hand_clean",
            "reorder_point",
            "safety_stock",
        )
    )

    q2_stockout_risk = (
        q1_features.alias("s")
        .join(
            inventory_daily.alias("i"),
            on=[
                F.col("s.transaction_date") == F.col("i.inventory_date"),
                F.col("s.product_id") == F.col("i.product_id"),
                F.col("s.store_id") == F.col("i.location_id"),
            ],
            how="left",
        )
        .withColumn("burn_rate_7d", F.coalesce(F.col("rolling_7d_avg"), F.lit(0.0)))
        .withColumn(
            "dsi",
            F.when(F.col("burn_rate_7d") > 0, F.col("stock_on_hand_clean") / F.col("burn_rate_7d")).otherwise(None),
        )
        .withColumn(
            "risk_level",
            F.when(F.col("dsi").isNull(), F.lit("UNKNOWN"))
            .when(F.col("dsi") < 2, F.lit("CRITICAL"))
            .when(F.col("dsi") < 5, F.lit("WARNING"))
            .otherwise(F.lit("NORMAL")),
        )
        .withColumn(
            "stockout_flag",
            F.when((F.col("stock_on_hand_clean") <= 0) & (F.col("burn_rate_7d") > 0), 1).otherwise(0),
        )
        .withColumn("year", F.year(F.col("s.transaction_date")))
        .withColumn("month", F.month(F.col("s.transaction_date")))
        .select(
            F.col("s.transaction_date").alias("date"),
            F.col("s.product_id"),
            F.col("s.category"),
            F.col("s.store_id").alias("location_id"),
            F.col("s.location_type"),
            F.col("s.region"),
            F.col("s.country"),
            "stock_on_hand_clean",
            "reorder_point",
            "safety_stock",
            "burn_rate_7d",
            "dsi",
            "risk_level",
            "stockout_flag",
            "year",
            "month",
        )
    )

    (
        q2_stockout_risk.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("year", "month")
        .saveAsTable(f"{catalog_name}.gold.gld_q2_stockout_risk")
    )

# COMMAND ----------

# Step 1: Create a lightweight trigger stream (sales updates drive Q1/Q2 refresh).
sales_trigger_stream = spark.readStream.table(f"{catalog_name}.silver.slv_fct_sales_transactions")

q_q1_q2 = (
    sales_trigger_stream.writeStream
    .foreachBatch(build_q1_q2_marts)
    .option("checkpointLocation", f"{checkpoint_root}/gold/q1_q2")
    .trigger(availableNow=True)
    .start()
)

q_q1_q2.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Micro-batch jobs for Q3 and Q4
# MAGIC Run this section on schedule (e.g., every 15-30 minutes) or after Q1/Q2 refresh.

# COMMAND ----------

def run_q3_q4_microbatch():
    sales_slv = spark.table(f"{catalog_name}.silver.slv_fct_sales_transactions")
    inventory_slv = spark.table(f"{catalog_name}.silver.slv_fct_inventory_levels")
    supplier_slv = spark.table(f"{catalog_name}.silver.slv_fct_supplier_performance")
    products_dim = spark.table(f"{catalog_name}.gold.gld_dim_products")
    locations_dim = spark.table(f"{catalog_name}.gold.gld_dim_locations")

    # -----------------------------
    # Q3: Inventory Efficiency
    # -----------------------------
    latest_sale = (
        sales_slv
        .groupBy("product_id", F.col("store_id").alias("location_id"))
        .agg(F.max("transaction_date").alias("last_sold_date"))
    )

    w_latest_snapshot = Window.partitionBy("product_id", "location_id").orderBy(F.col("snapshot_date").desc())

    inventory_latest = (
        inventory_slv
        .withColumn("rn", F.row_number().over(w_latest_snapshot))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    q3_inventory_efficiency = (
        inventory_latest
        .select(
            "product_id",
            "location_id",
            "snapshot_date",
            "stock_on_hand_clean",
            "reorder_point",
            "safety_stock"
        )
        .alias("i")
        .join(latest_sale.alias("s"), on=["product_id", "location_id"], how="left")
        .join(products_dim.select("product_id", "category", "shelf_life_days"), on="product_id", how="left")
        .join(locations_dim.select("location_id", "location_type", "region", "country"), on="location_id", how="left")
        .withColumn("stock_age_days", F.datediff(F.current_date(), F.col("last_sold_date")))
        .withColumn(
            "shelf_life_ratio",
            F.when(F.col("shelf_life_days") > 0, F.col("stock_age_days") / F.col("shelf_life_days")).otherwise(None),
        )
        .withColumn(
            "waste_flag",
            F.when(
                (F.col("stock_on_hand_clean") > 0)
                & (F.col("shelf_life_days").isNotNull())
                & (F.col("stock_age_days") > (F.col("shelf_life_days") * F.lit(0.75))),
                1,
            ).otherwise(0),
        )
        .withColumn(
            "efficiency_status",
            F.when(F.col("waste_flag") == 1, F.lit("AT_RISK_WASTE"))
            .when(F.col("stock_on_hand_clean") <= 0, F.lit("OUT_OF_STOCK"))
            .otherwise(F.lit("HEALTHY")),
        )
        .withColumn("year", F.year("snapshot_date"))
        .withColumn("month", F.month("snapshot_date"))
    )

    (
        q3_inventory_efficiency.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("year", "month")
        .saveAsTable(f"{catalog_name}.gold.gld_q3_inventory_efficiency")
    )

    # -----------------------------
    # Q4: Supplier Reliability
    # -----------------------------
    q4_supplier_reliability = (
        supplier_slv
        .join(products_dim.select("product_id", "category"), on="product_id", how="left")
        .groupBy("supplier_id", "product_id", "category")
        .agg(
            F.count("product_id").alias("total_orders"),
            F.sum(F.when(F.col("delivery_status") == "PENDING", 1).otherwise(0)).alias("pending_orders"),
            F.sum(F.when(F.col("delivery_status") == "LATE", 1).otherwise(0)).alias("late_orders"),
            F.sum(F.when(F.col("delivery_status").isin("ON_TIME", "EARLY"), 1).otherwise(0)).alias("on_time_or_early_orders"),
            F.avg("delay_days").alias("avg_delay_days"),
            F.stddev_samp("delay_days").alias("delay_stddev_days"),
            F.avg("lead_time_days").alias("avg_lead_time_days"),
            F.stddev_samp("lead_time_days").alias("lead_time_variability_days"),
            F.avg("defect_rate").alias("avg_defect_rate"),
        )
        .withColumn(
            "otif_rate",
            F.when(F.col("total_orders") > 0, F.col("on_time_or_early_orders") / F.col("total_orders")).otherwise(0.0),
        )
        .withColumn(
            "reliability_band",
            F.when((F.col("otif_rate") >= 0.9) & (F.coalesce(F.col("avg_delay_days"), F.lit(0.0)) <= 1), "HIGH")
            .when((F.col("otif_rate") >= 0.75) & (F.coalesce(F.col("avg_delay_days"), F.lit(0.0)) <= 3), "MEDIUM")
            .otherwise("LOW"),
        )
    )

    (
        q4_supplier_reliability.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{catalog_name}.gold.gld_q4_supplier_reliability")
    )

    q4_supplier_summary = (
        q4_supplier_reliability
        .groupBy("supplier_id")
        .agg(
            F.sum("total_orders").alias("total_orders"),
            F.sum("pending_orders").alias("pending_orders"),
            F.sum("late_orders").alias("late_orders"),
            F.sum("on_time_or_early_orders").alias("on_time_or_early_orders"),
            F.avg("avg_delay_days").alias("avg_delay_days"),
            F.avg("delay_stddev_days").alias("delay_stddev_days"),
            F.avg("avg_lead_time_days").alias("avg_lead_time_days"),
            F.avg("lead_time_variability_days").alias("lead_time_variability_days"),
            F.avg("avg_defect_rate").alias("avg_defect_rate"),
        )
        .withColumn(
            "otif_rate",
            F.when(F.col("total_orders") > 0, F.col("on_time_or_early_orders") / F.col("total_orders")).otherwise(0.0),
        )
        .withColumn(
            "reliability_band",
            F.when((F.col("otif_rate") >= 0.9) & (F.coalesce(F.col("avg_delay_days"), F.lit(0.0)) <= 1), "HIGH")
            .when((F.col("otif_rate") >= 0.75) & (F.coalesce(F.col("avg_delay_days"), F.lit(0.0)) <= 3), "MEDIUM")
            .otherwise("LOW"),
        )
    )

    (
        q4_supplier_summary.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{catalog_name}.gold.gld_q4_supplier_reliability_summary")
    )

    # -----------------------------
    # Q4b: Lead-Time Variability Feature Table
    # -----------------------------
    w_supplier_product_5 = Window.partitionBy("supplier_id", "product_id").orderBy("order_date").rowsBetween(-4, 0)

    q4_leadtime_features = (
        supplier_slv
        .filter(F.col("order_date").isNotNull())
        .withColumn("lead_time_var_5", F.variance("lead_time_days").over(w_supplier_product_5))
        .withColumn(
            "delay_lag_1",
            F.lag("delay_days", 1).over(Window.partitionBy("supplier_id", "product_id").orderBy("order_date"))
        )
        .withColumn(
            "delay_lag_7",
            F.lag("delay_days", 7).over(Window.partitionBy("supplier_id", "product_id").orderBy("order_date"))
        )
    )

    (
        q4_leadtime_features.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("order_date")
        .saveAsTable(f"{catalog_name}.gold.gld_q4_supplier_leadtime_features")
    )

# Execute periodic micro-batch refresh for Q3/Q4.
run_q3_q4_microbatch()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Notes
# MAGIC - This hybrid design is appropriate for assignment and real operations.
# MAGIC - Dashboard tables remain the same; only table freshness improves.
# MAGIC - Keep dimensions (`products`, `locations`) on scheduled batch refresh.