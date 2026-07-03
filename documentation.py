# Databricks notebook source
# MAGIC %sql
# MAGIC USE CATALOG retail_capstone;
# MAGIC USE SCHEMA retail_dw;
# MAGIC SHOW TABLES;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM watermark_control;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM audit_pipeline ORDER BY created_at DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM audit_ingestion ORDER BY created_at DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM reject_customers;
# MAGIC SELECT * FROM reject_products;
# MAGIC SELECT * FROM reject_orders;
# MAGIC SELECT * FROM reject_exchange_rates;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM dim_customer;
# MAGIC SELECT * FROM dim_product;
# MAGIC SELECT * FROM dim_date;
# MAGIC SELECT * FROM fact_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM agg_daily_sales;
# MAGIC SELECT * FROM agg_category_sales;