# Databricks notebook source
# MAGIC %run ./config

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime

config = get_project_config()

pipeline_run_id = "RUN_" + datetime.now().strftime("%Y%m%d%H%M%S")
batch_id = "BATCH_" + datetime.now().strftime("%Y%m%d%H%M%S")

print("GOLD LOAD STARTED")
print("Pipeline Run:", pipeline_run_id)
print("Batch ID:", batch_id)

silver_customers = spark.table(get_full_table_name("silver_customers"))
silver_products = spark.table(get_full_table_name("silver_products"))
silver_orders = spark.table(get_full_table_name("silver_orders"))
silver_exchange_rates = spark.table(get_full_table_name("silver_exchange_rates"))

dim_customer = (
    silver_customers
    .filter(col("current_flag") == "Y")
    .select(
        col("customer_id"),
        col("customer_name"),
        col("gender"),
        col("city"),
        col("state"),
        col("country"),
        col("email"),
        col("phone"),
        col("loyalty_tier"),
        col("registration_date"),
        col("start_date"),
        col("end_date"),
        col("current_flag")
    )
    .dropDuplicates(["customer_id"])
    .withColumn("customer_sk", monotonically_increasing_id())
    .withColumn("gold_created_at", current_timestamp())
)

dim_customer = dim_customer.select(
    "customer_sk",
    "customer_id",
    "customer_name",
    "gender",
    "city",
    "state",
    "country",
    "email",
    "phone",
    "loyalty_tier",
    "registration_date",
    "start_date",
    "end_date",
    "current_flag",
    "gold_created_at"
)

dim_customer.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    get_full_table_name(config["gold"]["dim_customer"])
)

print("dim_customer completed")

dim_product = (
    silver_products
    .select(
        col("product_id"),
        col("product_name"),
        col("category"),
        col("brand"),
        col("selling_price"),
        col("cost_price"),
        col("product_status"),
        col("snapshot_date")
    )
    .dropDuplicates(["product_id"])
    .withColumn("product_sk", monotonically_increasing_id())
    .withColumn("gold_created_at", current_timestamp())
)

dim_product = dim_product.select(
    "product_sk",
    "product_id",
    "product_name",
    "category",
    "brand",
    "selling_price",
    "cost_price",
    "product_status",
    "snapshot_date",
    "gold_created_at"
)

dim_product.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    get_full_table_name(config["gold"]["dim_product"])
)

print("dim_product completed")

dim_date = (
    silver_orders
    .select(col("order_date").alias("date_value"))
    .dropDuplicates()
    .filter(col("date_value").isNotNull())
    .withColumn("date_sk", date_format(col("date_value"), "yyyyMMdd").cast("int"))
    .withColumn("year", year(col("date_value")))
    .withColumn("month", month(col("date_value")))
    .withColumn("day", dayofmonth(col("date_value")))
    .withColumn("quarter", quarter(col("date_value")))
    .withColumn("day_name", date_format(col("date_value"), "EEEE"))
    .withColumn("month_name", date_format(col("date_value"), "MMMM"))
    .withColumn("gold_created_at", current_timestamp())
)

dim_date = dim_date.select(
    "date_sk",
    "date_value",
    "year",
    "month",
    "day",
    "quarter",
    "day_name",
    "month_name",
    "gold_created_at"
)

dim_date.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    get_full_table_name(config["gold"]["dim_date"])
)

print("dim_date completed")

customer_dim_df = spark.table(get_full_table_name(config["gold"]["dim_customer"]))
product_dim_df = spark.table(get_full_table_name(config["gold"]["dim_product"]))
date_dim_df = spark.table(get_full_table_name(config["gold"]["dim_date"]))

exchange_df = (
    silver_exchange_rates
    .select("rate_date", "currency_code", "exchange_rate")
    .dropDuplicates(["rate_date", "currency_code"])
)

fact_sales = (
    silver_orders.alias("o")
    .join(customer_dim_df.alias("c"), col("o.customer_id") == col("c.customer_id"), "left")
    .join(product_dim_df.alias("p"), col("o.product_id") == col("p.product_id"), "left")
    .join(date_dim_df.alias("d"), col("o.order_date") == col("d.date_value"), "left")
    .join(
        exchange_df.alias("e"),
        (col("o.order_date") == col("e.rate_date")) &
        (col("o.currency_code") == col("e.currency_code")),
        "left"
    )
    .select(
        col("o.order_id"),
        col("c.customer_sk"),
        col("p.product_sk"),
        col("d.date_sk"),
        col("o.customer_id"),
        col("o.product_id"),
        col("o.order_date"),
        col("o.quantity"),
        col("o.unit_price"),
        col("o.line_amount"),
        col("o.currency_code"),
        coalesce(col("e.exchange_rate"), lit(1.000000)).alias("exchange_rate"),
        (col("o.line_amount") / coalesce(col("e.exchange_rate"), lit(1.000000))).alias("amount_usd"),
        col("o.sales_channel"),
        col("o.order_status"),
        current_timestamp().alias("gold_created_at")
    )
)

fact_sales.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    get_full_table_name(config["gold"]["fact_sales"])
)

print("fact_sales completed")

agg_daily_sales = (
    fact_sales
    .groupBy("order_date", "currency_code")
    .agg(
        countDistinct("order_id").alias("total_orders"),
        sum("quantity").alias("total_quantity"),
        sum("line_amount").alias("total_sales_amount"),
        sum("amount_usd").alias("total_sales_usd")
    )
    .withColumn("gold_created_at", current_timestamp())
)

agg_daily_sales.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    get_full_table_name(config["gold"]["agg_daily_sales"])
)

print("agg_daily_sales completed")

product_dim_df = spark.table(get_full_table_name(config["gold"]["dim_product"]))

agg_category_sales = (
    fact_sales.alias("f")
    .join(product_dim_df.alias("p"), col("f.product_sk") == col("p.product_sk"), "left")
    .groupBy("p.category", "p.brand")
    .agg(
        countDistinct("f.order_id").alias("total_orders"),
        sum("f.quantity").alias("total_quantity"),
        sum("f.line_amount").alias("total_sales_amount"),
        sum("f.amount_usd").alias("total_sales_usd")
    )
    .withColumn("gold_created_at", current_timestamp())
)

agg_category_sales.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    get_full_table_name(config["gold"]["agg_category_sales"])
)

print("agg_category_sales completed")

audit_pipeline_table = get_full_table_name(config["audit"]["pipeline_table"])

audit_schema = StructType([
    StructField("pipeline_run_id", StringType(), False),
    StructField("batch_id", StringType(), False),
    StructField("pipeline_name", StringType(), False),
    StructField("run_mode", StringType(), False),
    StructField("start_time", TimestampType(), True),
    StructField("end_time", TimestampType(), True),
    StructField("status", StringType(), False),
    StructField("error_message", StringType(), True),
    StructField("created_at", TimestampType(), True)
])

audit_df = spark.createDataFrame(
    [(
        pipeline_run_id,
        batch_id,
        "gold",
        config["run_mode"],
        datetime.now(),
        datetime.now(),
        "SUCCESS",
        None,
        datetime.now()
    )],
    schema=audit_schema
)

audit_df.write.mode("append").saveAsTable(audit_pipeline_table)

print("GOLD LOAD COMPLETED SUCCESSFULLY")