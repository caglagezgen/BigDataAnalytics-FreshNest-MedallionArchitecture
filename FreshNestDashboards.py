# Databricks notebook source
# MAGIC %md
# MAGIC ## FreshNest Dashboards
# MAGIC 1. freshnest.gold.gld_q1_demand_features
# MAGIC    - Demand trend and volatility by product/store/region.
# MAGIC   1b. freshnest.gold.gld_q1_forecast_eval
# MAGIC   - Q1 forecast evaluation metrics (MAE/RMSE) using lag baselines.
# MAGIC
# MAGIC 2. freshnest.gold.gld_q2_stockout_risk
# MAGIC     - Stockout risk monitoring using DSI and risk levels.
# MAGIC
# MAGIC 3. freshnest.gold.gld_q3_inventory_efficiency
# MAGIC    - Inventory health, waste risk, and dormant stock indicators.
# MAGIC
# MAGIC 4. freshnest.gold.gld_q4_supplier_reliability
# MAGIC     - Supplier-product reliability metrics.
# MAGIC
# MAGIC 5. freshnest.gold.gld_q4_supplier_reliability_summary
# MAGIC    - Supplier ranking table (overall reliability).

# COMMAND ----------

# MAGIC %sql
# MAGIC -- GLOBAL FILTER DATASETS (DROPDOWNS)
# MAGIC -- Filter: Region
# MAGIC SELECT DISTINCT region
# MAGIC FROM freshnest.gold.gld_q2_stockout_risk
# MAGIC WHERE region IS NOT NULL
# MAGIC ORDER BY region;
# MAGIC
# MAGIC -- Filter: Category
# MAGIC SELECT DISTINCT category
# MAGIC FROM freshnest.gold.gld_q2_stockout_risk
# MAGIC WHERE category IS NOT NULL
# MAGIC ORDER BY category;
# MAGIC
# MAGIC -- Filter: Location
# MAGIC SELECT DISTINCT location_id
# MAGIC FROM freshnest.gold.gld_q2_stockout_risk
# MAGIC WHERE location_id IS NOT NULL
# MAGIC ORDER BY location_id;
# MAGIC
# MAGIC -- Filter: Supplier
# MAGIC SELECT supplier_id
# MAGIC FROM (
# MAGIC   SELECT 'ALL' AS supplier_id
# MAGIC   UNION ALL
# MAGIC   SELECT DISTINCT supplier_id
# MAGIC   FROM freshnest.gold.gld_q4_supplier_reliability_summary
# MAGIC   WHERE supplier_id IS NOT NULL
# MAGIC ) s
# MAGIC ORDER BY CASE WHEN supplier_id = 'ALL' THEN 0 ELSE 1 END, supplier_id;
# MAGIC
# MAGIC -- Filter: DSI Threshold Options
# MAGIC SELECT 1 AS dsi_threshold
# MAGIC UNION ALL SELECT 2
# MAGIC UNION ALL SELECT 3
# MAGIC UNION ALL SELECT 5
# MAGIC UNION ALL SELECT 7
# MAGIC UNION ALL SELECT 10;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- KPI CARDS (EXECUTIVE SUMMARY)
# MAGIC
# MAGIC SELECT
# MAGIC   ROUND(100.0 * SUM(CASE WHEN stockout_flag = 1 THEN 1 ELSE 0 END) / COUNT(*), 2) AS stockout_rate_pct
# MAGIC FROM freshnest.gold.gld_q2_stockout_risk
# MAGIC WHERE date = (SELECT MAX(date) FROM freshnest.gold.gld_q2_stockout_risk)
# MAGIC   AND (:region = 'ALL' OR region = :region)
# MAGIC   AND (:category = 'ALL' OR category = :category);
# MAGIC
# MAGIC -- KPI 2: Critical Risk Count (DSI < threshold)
# MAGIC -- Parameter: :dsi_threshold (default 2)
# MAGIC SELECT
# MAGIC   COUNT(*) AS critical_risk_count
# MAGIC FROM freshnest.gold.gld_q2_stockout_risk
# MAGIC WHERE date = (SELECT MAX(date) FROM freshnest.gold.gld_q2_stockout_risk)
# MAGIC   AND dsi IS NOT NULL
# MAGIC   AND dsi < CAST(:dsi_threshold AS DOUBLE)
# MAGIC   AND (:region = 'ALL' OR region = :region)
# MAGIC   AND (:category = 'ALL' OR category = :category);
# MAGIC
# MAGIC -- KPI 3: Supplier OTIF (%)
# MAGIC SELECT
# MAGIC   ROUND(100.0 * AVG(otif_rate), 2) AS supplier_otif_pct
# MAGIC FROM freshnest.gold.gld_q4_supplier_reliability_summary
# MAGIC WHERE (:supplier_id = 'ALL' OR supplier_id = :supplier_id);
# MAGIC
# MAGIC -- KPI 4: Q1 Forecast Evaluation (MAE / RMSE)
# MAGIC SELECT
# MAGIC   n_obs_lag_1,
# MAGIC   ROUND(mae_lag_1, 4) AS mae_lag_1,
# MAGIC   ROUND(rmse_lag_1, 4) AS rmse_lag_1,
# MAGIC   n_obs_lag_7,
# MAGIC   ROUND(mae_lag_7, 4) AS mae_lag_7,
# MAGIC   ROUND(rmse_lag_7, 4) AS rmse_lag_7,
# MAGIC   evaluated_at
# MAGIC FROM freshnest.gold.gld_q1_forecast_eval;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- VISUAL 1: REGIONAL RISK HEATMAP DATA
# MAGIC -- Purpose: Show regions with highest stockout pressure.
# MAGIC -- Optional params: :region, :category
# MAGIC WITH base AS (
# MAGIC   SELECT
# MAGIC     region,
# MAGIC     category,
# MAGIC     COUNT(*) AS total_product_location_rows,
# MAGIC     SUM(CASE WHEN stockout_flag = 1 THEN 1 ELSE 0 END) AS stockout_rows,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN stockout_flag = 1 THEN 1 ELSE 0 END) / COUNT(*), 2) AS stockout_rate_pct,
# MAGIC     ROUND(AVG(dsi), 2) AS avg_dsi
# MAGIC   FROM freshnest.gold.gld_q2_stockout_risk
# MAGIC   WHERE date = (SELECT MAX(date) FROM freshnest.gold.gld_q2_stockout_risk)
# MAGIC     AND (COALESCE(NULLIF(:region, ''), 'ALL') = 'ALL' OR region = :region)
# MAGIC     AND (COALESCE(NULLIF(:category, ''), 'ALL') = 'ALL' OR category = :category)
# MAGIC   GROUP BY region, category
# MAGIC ),
# MAGIC stats AS (
# MAGIC   SELECT
# MAGIC     MIN(stockout_rate_pct) AS min_rate,
# MAGIC     MAX(stockout_rate_pct) AS max_rate,
# MAGIC     AVG(stockout_rate_pct) AS avg_rate,
# MAGIC     STDDEV_SAMP(stockout_rate_pct) AS std_rate
# MAGIC   FROM base
# MAGIC )
# MAGIC SELECT
# MAGIC   b.region,
# MAGIC   b.category,
# MAGIC   b.total_product_location_rows,
# MAGIC   b.stockout_rows,
# MAGIC   b.stockout_rate_pct,
# MAGIC   b.avg_dsi,
# MAGIC   ROUND(
# MAGIC     CASE
# MAGIC       WHEN s.max_rate > s.min_rate THEN 100.0 * (b.stockout_rate_pct - s.min_rate) / (s.max_rate - s.min_rate)
# MAGIC       ELSE 50.0
# MAGIC     END,
# MAGIC     2
# MAGIC   ) AS heatmap_score,
# MAGIC   ROUND(
# MAGIC     CASE
# MAGIC       WHEN s.std_rate IS NOT NULL AND s.std_rate > 0 THEN (b.stockout_rate_pct - s.avg_rate) / s.std_rate
# MAGIC       ELSE 0.0
# MAGIC     END,
# MAGIC     2
# MAGIC   ) AS stockout_zscore
# MAGIC FROM base b
# MAGIC CROSS JOIN stats s
# MAGIC ORDER BY heatmap_score DESC, b.region, b.category;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- VISUAL 2: STOCK VS SALES MATRIX (SCATTER)
# MAGIC -- Purpose: Identify high-burn low-stock and low-burn high-stock items.
# MAGIC -- Optional params: :region, :category, :location_id
# MAGIC -- Window: Last 30 days from latest available date for better point coverage.
# MAGIC SELECT
# MAGIC   date,
# MAGIC   product_id,
# MAGIC   category,
# MAGIC   location_id,
# MAGIC   region,
# MAGIC   burn_rate_7d,
# MAGIC   stock_on_hand_clean,
# MAGIC   dsi,
# MAGIC   risk_level
# MAGIC FROM freshnest.gold.gld_q2_stockout_risk
# MAGIC WHERE date >= DATE_SUB((SELECT MAX(date) FROM freshnest.gold.gld_q2_stockout_risk), 30)
# MAGIC   AND burn_rate_7d IS NOT NULL
# MAGIC   AND stock_on_hand_clean IS NOT NULL
# MAGIC   AND (COALESCE(NULLIF(:region, ''), 'ALL') = 'ALL' OR region = :region)
# MAGIC   AND (COALESCE(NULLIF(:category, ''), 'ALL') = 'ALL' OR category = :category)
# MAGIC   AND (COALESCE(NULLIF(:location_id, ''), 'ALL') = 'ALL' OR location_id = :location_id);
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- VISUAL 3: INVENTORY AGE ANALYSIS (BAR)
# MAGIC -- Purpose: Monitor dead stock accumulation by aging buckets.
# MAGIC -- Optional params: :region, :location_id
# MAGIC WITH base AS (
# MAGIC   SELECT
# MAGIC     region,
# MAGIC     location_id,
# MAGIC     stock_age_days,
# MAGIC     stock_on_hand_clean
# MAGIC   FROM freshnest.gold.gld_q3_inventory_efficiency
# MAGIC   WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM freshnest.gold.gld_q3_inventory_efficiency)
# MAGIC     AND (COALESCE(NULLIF(:region, ''), 'ALL') = 'ALL' OR region = :region)
# MAGIC     AND (COALESCE(NULLIF(:location_id, ''), 'ALL') = 'ALL' OR location_id = :location_id)
# MAGIC ),
# MAGIC buckets AS (
# MAGIC   SELECT '<30 days' AS stock_age_bucket, 1 AS sort_order
# MAGIC   UNION ALL SELECT '30-90 days', 2
# MAGIC   UNION ALL SELECT '>90 days', 3
# MAGIC   UNION ALL SELECT 'Unknown', 4
# MAGIC ),
# MAGIC agg AS (
# MAGIC   SELECT
# MAGIC     CASE
# MAGIC       WHEN stock_age_days IS NULL THEN 'Unknown'
# MAGIC       WHEN stock_age_days < 30 THEN '<30 days'
# MAGIC       WHEN stock_age_days BETWEEN 30 AND 90 THEN '30-90 days'
# MAGIC       ELSE '>90 days'
# MAGIC     END AS stock_age_bucket,
# MAGIC     COUNT(*) AS product_location_count,
# MAGIC     SUM(stock_on_hand_clean) AS units_in_bucket
# MAGIC   FROM base
# MAGIC   GROUP BY 1
# MAGIC )
# MAGIC SELECT
# MAGIC   b.stock_age_bucket,
# MAGIC   COALESCE(a.product_location_count, 0) AS product_location_count,
# MAGIC   COALESCE(a.units_in_bucket, 0) AS units_in_bucket
# MAGIC FROM buckets b
# MAGIC LEFT JOIN agg a
# MAGIC   ON b.stock_age_bucket = a.stock_age_bucket
# MAGIC ORDER BY b.sort_order;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- VISUAL 4: SUPPLIER DELAY RANKING (BAR)
# MAGIC -- Purpose: Find worst-performing suppliers.
# MAGIC -- Optional params: :top_n (default 10), :supplier_id
# MAGIC WITH ranked AS (
# MAGIC   SELECT
# MAGIC     supplier_id,
# MAGIC     total_orders,
# MAGIC     late_orders,
# MAGIC     ROUND(avg_delay_days, 2) AS avg_delay_days,
# MAGIC     ROUND(delay_stddev_days, 2) AS delay_stddev_days,
# MAGIC     ROUND(100.0 * otif_rate, 2) AS otif_pct,
# MAGIC     reliability_band,
# MAGIC     ROW_NUMBER() OVER (ORDER BY avg_delay_days DESC, delay_stddev_days DESC) AS rn
# MAGIC   FROM freshnest.gold.gld_q4_supplier_reliability_summary
# MAGIC   WHERE (COALESCE(NULLIF(:supplier_id, ''), 'ALL') = 'ALL' OR supplier_id = :supplier_id)
# MAGIC )
# MAGIC SELECT
# MAGIC   supplier_id,
# MAGIC   total_orders,
# MAGIC   late_orders,
# MAGIC   avg_delay_days,
# MAGIC   delay_stddev_days,
# MAGIC   otif_pct,
# MAGIC   reliability_band
# MAGIC FROM ranked
# MAGIC WHERE rn <= COALESCE(CAST(NULLIF(:top_n, '') AS INT), 10)
# MAGIC ORDER BY rn;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- VISUAL 5: DELIVERY PERFORMANCE TREND (LINE)
# MAGIC -- Purpose: Distinguish one-off incidents vs persistent supplier issues.
# MAGIC -- Optional param: :supplier_id
# MAGIC WITH ranked AS (
# MAGIC   SELECT
# MAGIC     supplier_id,
# MAGIC     total_orders,
# MAGIC     late_orders,
# MAGIC     ROUND(avg_delay_days, 2) AS avg_delay_days,
# MAGIC     ROUND(delay_stddev_days, 2) AS delay_stddev_days,
# MAGIC     ROUND(100.0 * otif_rate, 2) AS otif_pct,
# MAGIC     reliability_band,
# MAGIC     ROW_NUMBER() OVER (ORDER BY avg_delay_days DESC, delay_stddev_days DESC) AS rn
# MAGIC   FROM freshnest.gold.gld_q4_supplier_reliability_summary
# MAGIC   WHERE (COALESCE(NULLIF(:supplier_id, ''), 'ALL') = 'ALL' OR supplier_id = :supplier_id)
# MAGIC )
# MAGIC SELECT
# MAGIC   supplier_id,
# MAGIC   total_orders,
# MAGIC   late_orders,
# MAGIC   avg_delay_days,
# MAGIC   delay_stddev_days,
# MAGIC   otif_pct,
# MAGIC   reliability_band
# MAGIC FROM ranked
# MAGIC WHERE rn <= COALESCE(CAST(NULLIF(:top_n, '') AS INT), 10)
# MAGIC ORDER BY rn;
# MAGIC
# MAGIC
# MAGIC -- =====================================
# MAGIC -- VISUAL 5: DELIVERY PERFORMANCE TREND (LINE)
# MAGIC -- =====================================
# MAGIC -- Purpose: Distinguish one-off incidents vs persistent supplier issues.
# MAGIC -- Optional params: :supplier_id, :top_n (default 5 when supplier_id=ALL)
# MAGIC -- Note: Weekly aggregation plus top-supplier scope improves readability.
# MAGIC WITH supplier_scope AS (
# MAGIC   SELECT
# MAGIC     supplier_id,
# MAGIC     AVG(delay_days) AS overall_avg_delay_days,
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     ROW_NUMBER() OVER (ORDER BY AVG(delay_days) DESC, COUNT(*) DESC) AS rn
# MAGIC   FROM freshnest.silver.slv_fct_supplier_performance
# MAGIC   WHERE order_date IS NOT NULL
# MAGIC     AND (COALESCE(NULLIF(:supplier_id, ''), 'ALL') = 'ALL' OR supplier_id = :supplier_id)
# MAGIC   GROUP BY supplier_id
# MAGIC ),
# MAGIC weekly AS (
# MAGIC   SELECT
# MAGIC     date_trunc('week', order_date) AS week_start,
# MAGIC     supplier_id,
# MAGIC     COUNT(*) AS total_orders,
# MAGIC     AVG(delay_days) AS avg_delay_days,
# MAGIC     SUM(CASE WHEN delivery_status = 'LATE' THEN 1 ELSE 0 END) AS late_orders,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN delivery_status IN ('ON_TIME', 'EARLY') THEN 1 ELSE 0 END) / COUNT(*), 2) AS otif_pct
# MAGIC   FROM freshnest.silver.slv_fct_supplier_performance
# MAGIC   WHERE order_date IS NOT NULL
# MAGIC     AND (COALESCE(NULLIF(:supplier_id, ''), 'ALL') = 'ALL' OR supplier_id = :supplier_id)
# MAGIC   GROUP BY date_trunc('week', order_date), supplier_id
# MAGIC )
# MAGIC SELECT
# MAGIC   w.week_start AS order_date,
# MAGIC   w.supplier_id,
# MAGIC   w.total_orders,
# MAGIC   w.avg_delay_days,
# MAGIC   w.late_orders,
# MAGIC   w.otif_pct
# MAGIC FROM weekly w
# MAGIC INNER JOIN supplier_scope s
# MAGIC   ON w.supplier_id = s.supplier_id
# MAGIC WHERE s.rn <= CASE
# MAGIC   WHEN COALESCE(NULLIF(:supplier_id, ''), 'ALL') = 'ALL'
# MAGIC     THEN COALESCE(CAST(NULLIF(:top_n, '') AS INT), 5)
# MAGIC   ELSE 1
# MAGIC END
# MAGIC ORDER BY order_date, supplier_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- VISUAL 6: FORECAST BASELINE ERROR COMPARISON (BAR)
# MAGIC -- Purpose: Compare lag-1 vs lag-7 baseline forecast error.
# MAGIC SELECT
# MAGIC   metric,
# MAGIC   value
# MAGIC FROM (
# MAGIC   SELECT 'MAE (Lag-1)' AS metric, mae_lag_1 AS value FROM freshnest.gold.gld_q1_forecast_eval
# MAGIC   UNION ALL
# MAGIC   SELECT 'RMSE (Lag-1)' AS metric, rmse_lag_1 AS value FROM freshnest.gold.gld_q1_forecast_eval
# MAGIC   UNION ALL
# MAGIC   SELECT 'MAE (Lag-7)' AS metric, mae_lag_7 AS value FROM freshnest.gold.gld_q1_forecast_eval
# MAGIC   UNION ALL
# MAGIC   SELECT 'RMSE (Lag-7)' AS metric, rmse_lag_7 AS value FROM freshnest.gold.gld_q1_forecast_eval
# MAGIC ) x
# MAGIC ORDER BY metric;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- VISUAL 7: Q1 DEMAND TREND BY REGION/CATEGORY (LINE)
# MAGIC -- Purpose: Directly answer Q1 demand pattern changes over time by product and region.
# MAGIC -- Optional params: :region, :category
# MAGIC SELECT
# MAGIC   date_trunc('month', transaction_date) AS month,
# MAGIC   region,
# MAGIC   category,
# MAGIC   SUM(daily_units_sold) AS monthly_units_sold,
# MAGIC   AVG(rolling_7d_avg) AS avg_rolling_7d_demand,
# MAGIC   AVG(rolling_7d_volatility) AS avg_rolling_7d_volatility
# MAGIC FROM freshnest.gold.gld_q1_demand_features
# MAGIC WHERE (COALESCE(NULLIF(:region, ''), 'ALL') = 'ALL' OR region = :region)
# MAGIC   AND (COALESCE(NULLIF(:category, ''), 'ALL') = 'ALL' OR category = :category)
# MAGIC GROUP BY date_trunc('month', transaction_date), region, category
# MAGIC ORDER BY month, region, category;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- VISUAL 8: Q4 SUPPLIER RELIABILITY TREND (LINE)
# MAGIC -- Purpose: Track supplier reliability over time using Gold-level features.
# MAGIC -- Optional params: :supplier_id, :top_n (default 5 when supplier_id=ALL)
# MAGIC -- Note: Top-N scope avoids overcrowded line charts.
# MAGIC WITH supplier_scope AS (
# MAGIC   SELECT
# MAGIC     supplier_id,
# MAGIC     AVG(delay_days) AS overall_avg_delay_days,
# MAGIC     ROW_NUMBER() OVER (ORDER BY AVG(delay_days) DESC, COUNT(*) DESC) AS rn
# MAGIC   FROM freshnest.gold.gld_q4_supplier_leadtime_features
# MAGIC   WHERE order_date IS NOT NULL
# MAGIC     AND (COALESCE(NULLIF(:supplier_id, ''), 'ALL') = 'ALL' OR supplier_id = :supplier_id)
# MAGIC   GROUP BY supplier_id
# MAGIC ),
# MAGIC daily AS (
# MAGIC   SELECT
# MAGIC     date_trunc('week', order_date) AS order_date,
# MAGIC     supplier_id,
# MAGIC     AVG(delay_days) AS avg_delay_days,
# MAGIC     AVG(lead_time_days) AS avg_lead_time_days,
# MAGIC     AVG(lead_time_var_5) AS avg_lead_time_var_5
# MAGIC   FROM freshnest.gold.gld_q4_supplier_leadtime_features
# MAGIC   WHERE order_date IS NOT NULL
# MAGIC     AND (COALESCE(NULLIF(:supplier_id, ''), 'ALL') = 'ALL' OR supplier_id = :supplier_id)
# MAGIC   GROUP BY date_trunc('week', order_date), supplier_id
# MAGIC )
# MAGIC SELECT
# MAGIC   d.order_date,
# MAGIC   d.supplier_id,
# MAGIC   d.avg_delay_days,
# MAGIC   d.avg_lead_time_days,
# MAGIC   d.avg_lead_time_var_5
# MAGIC FROM daily d
# MAGIC INNER JOIN supplier_scope s
# MAGIC   ON d.supplier_id = s.supplier_id
# MAGIC WHERE s.rn <= CASE
# MAGIC   WHEN COALESCE(NULLIF(:supplier_id, ''), 'ALL') = 'ALL'
# MAGIC     THEN COALESCE(CAST(NULLIF(:top_n, '') AS INT), 5)
# MAGIC   ELSE 1
# MAGIC END
# MAGIC ORDER BY d.order_date, d.supplier_id;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- WHAT-IF QUERY: DSI THRESHOLD SENSITIVITY
# MAGIC -- Purpose: Interactive scenario to see how critical item count changes with threshold.
# MAGIC -- Parameter: :dsi_threshold
# MAGIC SELECT
# MAGIC   region,
# MAGIC   COUNT(*) AS critical_items
# MAGIC FROM freshnest.gold.gld_q2_stockout_risk
# MAGIC WHERE date = (SELECT MAX(date) FROM freshnest.gold.gld_q2_stockout_risk)
# MAGIC   AND dsi IS NOT NULL
# MAGIC   AND dsi < COALESCE(CAST(NULLIF(:dsi_threshold, '') AS DOUBLE), 2.0)
# MAGIC   AND (COALESCE(NULLIF(:category, ''), 'ALL') = 'ALL' OR category = :category)
# MAGIC GROUP BY region
# MAGIC ORDER BY critical_items DESC;
# MAGIC