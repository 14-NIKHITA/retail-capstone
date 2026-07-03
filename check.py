# Databricks notebook source
# MAGIC %sql
# MAGIC USE CATALOG retail_capstone;
# MAGIC USE SCHEMA retail_dw;
# MAGIC SHOW TABLES;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM bronze_customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM bronze_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM bronze_exchange_rates;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM silver_customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM silver_products;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM silver_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM silver_exchange_rates;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM reject_customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM reject_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM reject_products;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM reject_exchange_rates;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM watermark_control;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM dim_customer;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM dim_product;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM dim_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM fact_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM agg_daily_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM agg_category_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM audit_pipeline
# MAGIC ORDER BY created_at DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM audit_ingestion
# MAGIC ORDER BY created_at DESC;