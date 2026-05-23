# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC ## Understanding the Case and Selected Research Questions
# MAGIC FreshNest Retail is a medium-sized enterprise facing a "data-rich, insight-poor" crisis. While the company collects significant operational data, it is currently siloed in disparate files and systems, preventing holistic analysis. This lack of integration has led to reactive supply chain failures, specifically: frequent stockouts of high-demand items, accumulation of excess inventory (waste), and unreliable supplier deliveries. The plan is to transition FreshNest from fragmented data storage to a centralised Big Data solution that enables proactive decision-making and dashboard-based monitoring.
# MAGIC
# MAGIC ### Selected Research Questions:
# MAGIC
# MAGIC - **Question1: How do sales demand patterns vary across time, products, and regions?** This question addresses the fundamental need to understand market volatility and demand.
# MAGIC -  **Question2: Which products and locations are at the highest risk of stockouts?** This addresses the management requirement for "risk monitoring" and "inventory risk".
# MAGIC -  **Question3: How efficiently is inventory being managed across warehouses and stores?** This question is important for the identification of internal operations efficiently.
# MAGIC -  **Question4: Which suppliers show consistent delivery delays or poor reliability?** I have chosen this question instead of question 5 because this is a fact-based question that uses two columns(Expected_Delivery_Date and Actual_Delivery_Date) from our dataset, which is available to answer. Therefore, improving the supply chain involves identifying underperforming logistics providers to minimise delays and costs. It will help us to understand "supplier reliability".

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS freshnest;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %sql
# MAGIC USE catalog freshnest;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS freshnest.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS freshnest.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS freshnest.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW DATABASES FROM freshnest;

# COMMAND ----------

# %sql
# DROP CATALOG IF EXISTS freshnest CASCADE;