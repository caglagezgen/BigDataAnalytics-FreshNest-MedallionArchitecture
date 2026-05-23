# A Big Data Analytics Plan For FreshNest Company
1. Understanding the Case and Selected Research Questions
FreshNest Retail is a medium-sized enterprise facing a "data-rich, insight-poor" crisis. While the company collects significant operational data, it is currently siloed in disparate files and systems, preventing holistic analysis. This lack of integration has led to reactive supply chain failures, specifically: frequent stockouts of high-demand items, accumulation of excess inventory (waste), and unreliable supplier deliveries. The plan is to transition FreshNest from fragmented data storage to a centralised Big Data solution that enables proactive decision-making and dashboard-based monitoring
Selected Research Questions:
Question1: How do sales demand patterns vary across time, products, and regions? 
- This question addresses the fundamental need to understand market volatility and demand.
Question2: Which products and locations are at the highest risk of stockouts?
- This addresses the management requirement for "risk monitoring” and “inventory risk”. 
Question3: How efficiently is inventory being managed across warehouses and stores?
-  This question is important for the identification of internal operations efficiently.
 Question4: Which suppliers show consistent delivery delays or poor reliability?
  - I have chosen this question instead of question 5 because this is a fact-based question that uses two columns(Expected_Delivery_Date and Actual_Delivery_Date) from our dataset, which is available to answer. Therefore, improving the supply chain involves identifying underperforming logistics providers to minimise delays and costs. It will help us to understand “supplier reliability”.

2. Data Description and Understanding 

## 2.1 Dataset Descriptions										
## 2.1.1 Inventory Levels(inventory_levels.csv)								
A snapshot of stock positions across the network. It tracks how much product is physically available versus how much should be there.
snapshot_date (Timestamp): The specific point in time the stock was counted.
stock_on_hand (Integer): Current available quantity.
reorder_point (Integer): The threshold that should trigger a new order.
safety_stock (Integer): Buffer stock level.
Potential Data Quality Issues(PDQI):
Negative Stock Values: stock_on_hand shows positive values in the system when the shelf is physically empty.
Missing Snapshots and Duplicate Snapshots: If a day is missing from the data, we cannot assume 0 stock; we may need to forward-fill the previous day's value. There is a risk of having multiple rows for the same product_id, location_id, and snapshot_date.
## 2.1.2 Sales Transactions(sales_transactions.csv)
The primary source for demand analysis. It records individual customer purchases at the store level.
transaction_id (String): Unique key for deduplication.
date (Timestamp): Critical for time-series analysis (Daily/Weekly/Monthly demand).
product_id & store_id (String): Foreign keys linking to Product and Location dimensions.
quantity_sold (Integer): The primary metric for demand volume.
promotion_flag(Binary): Promotion identifier as 0 and 1. But I couldn’t find out how to ingest with a binary data type(received some errors), so I have used it as an integer data type.
PDQI:
Negative Values: quantity_sold could be negative (indicating returns), which must be filtered or handled separately from gross sales.
Timezone differences or future dates: Timestamps occurring in the future due to system clock errors.
## 2.1.3 Supplier Performance(supplier_performance.csv)
Tracks the procurement lifecycle, measuring how well external vendors fulfil orders.
supplier_id (String): Identifies the vendor.
expected_delivery_date vs. actual_delivery_date (Timestamp): The comparison of these two columns calculates the "Delay Variance.”    
units_received: The quantity of received items.
defect_rate (Float): Quality control metric.
PDQI:
Null Actual Dates: If actual_delivery_date is NULL, it implies the delivery never arrived, which must be handled (e.g., flag as "Lost" or "Pending").
Inconsistent Units: units_received greater than units_ordered (over-delivery error).

## 2.1.4 Logistics Deliveries(logistics_deliveries.csv)
Record of detailed shipping logs (transit times).
origin & destination location: The starting and final destination.
 dispatch_date & arrival_date: The time that the delivery leaves and reaches the final destination.
actual_duration_hours (Integer): Used to measure transit efficiency.
transport_cost (Float): Financial metric for logistics.
PDQI:
Impossible Timestamps: arrival_date occurring before dispatch_date.
## 2.1.5 Products(products.csv)
The central dimension table provides context for "Product IDs.”
product_id (String): Primary Key.
category (String): Essential for aggregating trends (e.g., "Dairy" vs. "Electronics").
shelf_life_days (Integer): Critical for Q3 (Efficiency) to identify perishable goods at risk of spoilage.
PDQI:
Duplicate IDs: Same product listed twice with slightly different names.
Missing Categories: Null values in the category will create "Unknown" groups in dashboard reporting.
## 2.1.6 Locations(locations.csv)
(location_id, location_name, location_type, region, country)
The record of distribution countries.
location_id (String): Primary Key.
region & country (String): Used for the geospatial heatmap in the dashboard.
PDQI:
Missing Values: Null values in the region, etc.

## 2.2 Data Linkage Strategy (Schema Design)
We will implement a Star Schema with central "Fact" tables (Transactions, Inventory) linked to descriptive "Dimension" tables (Products, Locations).
Link 1: Stockout Analysis (Q1 & Q2):
- Connection: Left Join sales_transactions with inventory_levels using Product, Store, and Date.- Why: Correlating zero sales with zero stock statistically confirms a "Stockout Event" versus low demand.
Link 2: Inventory Efficiency (Q3):
- Connection: Join inventory_levels with products via product_id.
- Why: Compares stock duration against shelf_life_days. This "Freshness Rule" flags "Dead Stock" or "Spoiled" items for efficiency reporting.
Link 3: Supplier Reliability (Q4):
-Connection: Join supplier_performance with products.- Why: Adds category context (e.g., Frozen vs. Ambient) to delay analysis, helping identify if issues stem from the supplier or product complexity




## Task 3: Data Ingestion and Processing Plan
We will build a Databricks Lakehouse using the Medallion Architecture (Bronze, Silver, Gold) governed by Unity Catalog for ACID compliance and scalability.

## 3.1 Data Storage Strategy
Raw Landing Zone (Volumes): Use Unity Catalog Volumes (e.g., /Volumes/workspace/default/freshnest_dataset/inventory_levels.csv) for secure, governed storage of incoming CSVs, replacing complex cloud mounts.
Processed Data (Delta Tables): Store structured data in Delta Lake format. Delta's ACID transactions prevent corruption during failures, critical for reliable analytics.
## 3.2 Data Ingestion Plan (Hybrid Strategy)
Dimensions (Products, Locations): Batch Full Load. Since these changes occur infrequently, we use the standard Batch API with Overwrite mode to maintain an accurate master list.
Facts(Sales, Inventory): Databricks Auto Loader(Streaming). We use spark.readStream.format("cloudFiles") with Append mode. This scales efficiently for high volumes and builds the permanent history required for Q1 (Demand Patterns).
## 3.3 Cleaning and Preprocessing (Silver Layer)
Deduplication (Sales): Apply dropDuplicates(['transaction_id']) to prevent revenue over-reporting from duplicate records
Null Handling (Inventory): Impute missing stock_on_hand with 0. Missing snapshots imply zero availability, which is required to trigger Q2 Stockout alerts.
Date Standardisation (Supplier): Cast dates to TimestampType. Flag NULL actual_delivery_date as "Pending" rather than dropping, ensuring non-deliveries are captured in Q4 delay metrics.
## 3.4 Transformation & Feature Engineering (Gold Layer)
- Stockout Risk (Q1 & Q2):
- Logic: Left Join Sales and Inventory. Calculate "Burn Rate" (7-day Avg Sales).
- Metric: DSI (Days Sales of Inventory) = Current Stock / Burn Rate.Action: If DSI < 2, flag as Risk_Alert = True for dashboard warnings.
- Supplier Reliability (Q4):
- Logic: Aggregate by supplier_id. Calculate Delay = Actual - Expected Date.
- Metric: Compute Mean Delay and Variance.
- Action: Variance reveals erratic, unpredictable suppliers hidden by simple averages.
- Inventory Efficiency (Q3):
- Logic: Join Inventory with Products.
- Metric: Stock Age Ratio. Compare stock duration to shelf_life_days.Action: If duration > 75% of shelf life, flag as "Waste" to identify "Dead Stock".
## Task 4: Data Analytics Plan
We will leverage Gold Layer tables to perform advanced analytics, moving from descriptive reporting to diagnostic and predictive insights using PySpark and Python libraries.
## 4.1 Q1: Sales Demand Patterns (Descriptive & Predictive)
We will use Descriptive Analytics to visualise baselines and Predictive Analytics to forecast volume.
Time-Series Decomposition will isolate Trend, Seasonality, and Residuals. Cohort Analysis will group products by Launch Date to track maturity.
PySpark Operations:
Window Functions: Window.partitionBy("category").orderBy("date") with F.lag() calculates Month-over-Month (MoM) Growth Rates.
Date Truncation: F.date_trunc('month') aggregates daily noise into smoother trends.
Python Libraries: Facebook Prophet is selected for forecasting because it robustly handles missing data and holidays, unlike standard regression.
## 4.2 Q2: Stockout Risk Analysis (Diagnostic & Prescriptive)
Diagnostic (identifying causes) and Prescriptive (triggering reorders).
Gap Analysis compares Stock vs. Burn Rate. The core KPI is Days Sales of Inventory (DSI), which normalises risk across fast vs. slow-moving goods.
PySpark Operations:
Alerting: F.when(F.col("DSI") < 2, "CRITICAL") creates immediate flags.
Optimisation: We use a Broadcast Hash Join (F.broadcast(df_inventory)) to efficiently link small inventory tables to massive sales history.
Streaming: Structured Streaming (Auto Loader) will ingest sales in real-time, using sliding windows (F.window) to trigger instant stockout alerts rather than waiting for nightly batches.
## 4.3 Q3: Inventory Efficiency (Descriptive)
Descriptive Analytics to identify waste.
ABC Analysis classifies inventory by value (A=Top 20%, C=Bottom 50%) to identify "Dead Stock." Turnover Ratio measures velocity.
PySpark Operations:
Ranking: F.ntile(3) buckets items into A/B/C classes natively on the full dataset.
Aging: F.datediff(F.current_date(), F.col("last_sold_date")) calculates "Days Dormant."
Visuals: Databricks Notebook Visualisations (Boxplots) will highlight outlier warehouses holding obsolete stock.
## 4.4 Q4: Supplier Reliability (Diagnostic)
Diagnostic Analytics focusing on volatility.
Variance Analysis measures the standard deviation of delays to identify unpredictable suppliers. Hypothesis Testing checks if order volume correlates with delay duration.
PySpark Operations:
Statistics: F.stddev_samp("delay_days") quantifies delivery volatility.
Correlation: df.stat.corr("units_ordered", "delay_days") performs scalable statistical testing without exporting data.
Visuals: Databricks SQL Histograms will plot Lead Time Distributions; wide curves indicate poor process control.

## Task 5: Data Visualisation and Dashboard Plan
To transform the analytical insights from the Gold Layer into actionable business intelligence, we will design the "FreshNest Supply Chain Command Center." This dashboard will be built using Databricks SQL Dashboards, connecting directly to our Gold Delta Tables to ensure executives see live data without delays.5.1 Executive Summary
Target Audience: Senior Management.
Key KPIs:
Stockout Rate (%): Percentage of active items out of stock (Q2).
Projected Revenue: 30-day forecast from Prophet model (Q1).
Supplier On-Time In-Full(OTIF): Global On-Time In-Full percentage (Q4).
Visualisation 1: Regional Risk Map (Heatmap)
Geospatial map colouring regions by risk level.
Instantly highlights which regions (Q1) face stockout crises (Q2), enabling focused management intervention.
## 5.2 Inventory Operations (Efficiency & Risk)
Target Audience: Warehouse Managers.
Visualisation 2: Stock vs. Sales Matrix (Scatter Plot)
 Plots "Burn Rate" (x) vs. "Current Stock" (y).
Identifies patterns: High Sales/Low Stock = Stockout Risk (Q2); Low Sales/High Stock = Waste (Q3).
Visualisation 3: Inventory Age Analysis (Bar Chart)
Groups inventory by age buckets (<30, >90 days).
Visually highlights "Dead Stock" accumulation, directly answering efficiency questions (Q3).

## 5.3 Supplier Reliability
Target Audience: Procurement Team.
Visualisation 4: Supplier Delay Ranking (Horizontal Bar Chart)
Suppliers ranked by average delay (descending).
Immediately identifies worst-performing vendors (Q4).
Visualisation 5: Delivery Performance Trend (Line Chart)
Delay rates over time.
Distinguishes between one-time incidents and consistent long-term failure (Q4).

## 5.4 Databricks Implementation Features
Filters: We will add dropdown filters (e.g., "Select Region," "Select Category") to the top of the dashboard so users can slice the data dynamically.
SQL Alerts: Automated emails sent to supply chain teams if Stockout Rate > 5%.
Data Genie: Natural language querying (e.g., "Show top 3 delayed suppliers").