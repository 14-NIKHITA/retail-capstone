# Databricks notebook source
# MAGIC %run ./config

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from delta.tables import DeltaTable
from datetime import datetime

config = get_project_config()

pipeline_run_id = "RUN_" + datetime.now().strftime("%Y%m%d%H%M%S")
batch_id = "BATCH_" + datetime.now().strftime("%Y%m%d%H%M%S")

print("SILVER LOAD STARTED")
print("Pipeline Run:", pipeline_run_id)
print("Batch ID:", batch_id)

# =============================
# COMMON FUNCTIONS
# =============================

def table_exists(table_name):
    try:
        spark.table(table_name).limit(1).count()
        return True
    except:
        return False


def standardize_column_names(df):
    rename_map = {
        "OrderID": "order_id",
        "CustomerID": "customer_id",
        "ProductID": "product_id",
        "OrderDate": "order_date",
        "UnitPrice": "unit_price",
        "StoreCode": "store_code",
        "ProductName": "product_name",
        "SubCategory": "sub_category",
        "CostPrice": "cost_price",
        "SnapshotDate": "snapshot_date",
        "FirstName": "first_name",
        "LastName": "last_name",
        "UpdatedAt": "updated_at",
        "asOfDate": "as_of_date",
        "rateGroups": "rate_groups"
    }

    for old_col, new_col in rename_map.items():
        if old_col in df.columns:
            df = df.withColumnRenamed(old_col, new_col)

    for old_col in df.columns:
        df = df.withColumnRenamed(old_col, old_col.lower())

    return df


def clean_number(column_name):
    return regexp_replace(col(column_name), "[$,]", "")


def get_last_watermark(source_name):
    watermark_table = get_full_table_name(config["watermark"]["table"])

    if not table_exists(watermark_table):
        return "1900-01-01 00:00:00"

    wm_df = (
        spark.table(watermark_table)
        .filter(col("source_name") == source_name)
        .select("last_watermark_value")
    )

    if wm_df.count() == 0:
        return "1900-01-01 00:00:00"

    return wm_df.collect()[0]["last_watermark_value"]


def update_watermark(source_name, watermark_column, watermark_value):
    watermark_table = get_full_table_name(config["watermark"]["table"])

    update_df = spark.createDataFrame(
        [(source_name, watermark_column, str(watermark_value), datetime.now(), datetime.now())],
        ["source_name", "watermark_column", "last_watermark_value", "last_successful_run", "updated_at"]
    )

    if not table_exists(watermark_table):
        (
            update_df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(watermark_table)
        )
        return

    update_df.createOrReplaceTempView("watermark_update")

    spark.sql(f"""
        MERGE INTO {watermark_table} target
        USING watermark_update source
        ON target.source_name = source.source_name
        WHEN MATCHED THEN UPDATE SET
            target.watermark_column = source.watermark_column,
            target.last_watermark_value = source.last_watermark_value,
            target.last_successful_run = source.last_successful_run,
            target.updated_at = source.updated_at
        WHEN NOT MATCHED THEN INSERT *
    """)


def write_rejects(source_name, reject_df, reject_reason):
    if reject_df.count() == 0:
        return 0

    source_config = get_source_config(source_name)
    reject_table = get_full_table_name(source_config["reject_table"])

    final_reject_df = (
        reject_df
        .withColumn("source_name", lit(source_name))
        .withColumn("reject_reason", lit(reject_reason))
        .withColumn("raw_record", to_json(struct("*")))
        .withColumn("pipeline_run_id", lit(pipeline_run_id))
        .withColumn("batch_id", lit(batch_id))
        .withColumn("rejected_at", current_timestamp())
        .select(
            "source_name",
            "reject_reason",
            "raw_record",
            "pipeline_run_id",
            "batch_id",
            "rejected_at"
        )
    )

    final_reject_df.write.mode("append").saveAsTable(reject_table)
    return final_reject_df.count()


def write_ingestion_audit(source_name, table_name, records_read, records_inserted, records_rejected):
    audit_table = get_full_table_name(config["audit"]["ingestion_table"])

    audit_schema = StructType([
        StructField("pipeline_run_id", StringType(), False),
        StructField("batch_id", StringType(), False),
        StructField("source_name", StringType(), False),
        StructField("layer_name", StringType(), False),
        StructField("table_name", StringType(), False),
        StructField("file_path", StringType(), True),
        StructField("records_read", LongType(), True),
        StructField("records_inserted", LongType(), True),
        StructField("records_rejected", LongType(), True),
        StructField("load_status", StringType(), False),
        StructField("error_message", StringType(), True),
        StructField("created_at", TimestampType(), True)
    ])

    audit_df = spark.createDataFrame(
        [(
            pipeline_run_id,
            batch_id,
            source_name,
            "silver",
            table_name,
            None,
            records_read,
            records_inserted,
            records_rejected,
            "SUCCESS",
            None,
            datetime.now()
        )],
        schema=audit_schema
    )

    audit_df.write.mode("append").saveAsTable(audit_table)


# =============================
# CUSTOMERS - SCD TYPE 2
# =============================

def process_customers():
    source_name = "customers"
    print("Processing silver source: customers")

    sc = get_source_config(source_name)
    bronze_table = get_full_table_name(sc["bronze_table"])
    silver_table = get_full_table_name(sc["silver_table"])

    last_wm = get_last_watermark(source_name)

    bronze_df = standardize_column_names(spark.table(bronze_table))

    typed_df = (
        bronze_df
        .select(
            col("customer_id"),
            concat_ws(" ", col("first_name"), col("last_name")).alias("customer_name"),
            col("first_name"),
            col("last_name"),
            col("email"),
            col("phone"),
            col("city"),
            col("state"),
            expr("try_cast(updated_at as timestamp)").alias("updated_at")
        )
        .withColumn("country", lit("India"))
        .withColumn("gender", lit("Unknown"))
        .withColumn("loyalty_tier", lit("Standard"))
        .withColumn("registration_date", to_date(col("updated_at")))
        .filter(col("updated_at") > expr(f"timestamp('{last_wm}')"))
    )

    records_read = typed_df.count()

    valid_df = (
        typed_df
        .filter(
            col("customer_id").isNotNull() &
            col("customer_name").isNotNull() &
            col("updated_at").isNotNull()
        )
        .withColumn("customer_name", initcap(trim(col("customer_name"))))
        .withColumn("first_name", initcap(trim(col("first_name"))))
        .withColumn("last_name", initcap(trim(col("last_name"))))
        .withColumn("email", lower(coalesce(trim(col("email")), lit("not_available@example.com"))))
        .withColumn("phone", coalesce(trim(col("phone")), lit("Not Available")))
        .withColumn("city", initcap(coalesce(trim(col("city")), lit("Unknown"))))
        .withColumn("state", upper(coalesce(trim(col("state")), lit("Unknown"))))
        .withColumn("country", lit("India"))
        .withColumn("gender", lit("Unknown"))
        .withColumn("loyalty_tier", lit("Standard"))
        .dropDuplicates(["customer_id", "updated_at"])
    )

    reject_df = typed_df.subtract(valid_df.select(typed_df.columns))
    rejected_count = write_rejects(source_name, reject_df, "CUSTOMER_VALIDATION_FAILED")

    final_df = (
        valid_df
        .withColumn("start_date", current_date())
        .withColumn("end_date", lit(None).cast("date"))
        .withColumn("current_flag", lit("Y"))
        .withColumn("silver_created_at", current_timestamp())
        .withColumn("silver_updated_at", current_timestamp())
    )

    if final_df.count() == 0:
        inserted_count = 0

    elif not table_exists(silver_table):
        final_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(silver_table)
        inserted_count = final_df.count()

    else:
        current_df = spark.table(silver_table).filter(col("current_flag") == "Y")

        changed_df = (
            final_df.alias("src")
            .join(current_df.alias("tgt"), "customer_id", "left")
            .filter(
                col("tgt.customer_id").isNull() |
                (coalesce(col("src.customer_name"), lit("")) != coalesce(col("tgt.customer_name"), lit(""))) |
                (coalesce(col("src.email"), lit("")) != coalesce(col("tgt.email"), lit(""))) |
                (coalesce(col("src.phone"), lit("")) != coalesce(col("tgt.phone"), lit(""))) |
                (coalesce(col("src.city"), lit("")) != coalesce(col("tgt.city"), lit(""))) |
                (coalesce(col("src.state"), lit("")) != coalesce(col("tgt.state"), lit("")))
            )
            .select("src.*")
        )

        changed_df.createOrReplaceTempView("customers_changed")

        spark.sql(f"""
            MERGE INTO {silver_table} target
            USING customers_changed source
            ON target.customer_id = source.customer_id
            AND target.current_flag = 'Y'
            WHEN MATCHED THEN UPDATE SET
                target.end_date = current_date(),
                target.current_flag = 'N',
                target.silver_updated_at = current_timestamp()
        """)

        changed_df.write.format("delta").mode("append").saveAsTable(silver_table)
        inserted_count = changed_df.count()

    if valid_df.count() > 0:
        max_wm = valid_df.agg(max("updated_at")).collect()[0][0]
        update_watermark(source_name, "updated_at", max_wm)

    write_ingestion_audit(source_name, sc["silver_table"], records_read, inserted_count, rejected_count)
    print(f"customers silver completed | read={records_read}, inserted_or_updated={inserted_count}, rejected={rejected_count}")


# =============================
# PRODUCTS - TYPE 1 MERGE
# =============================

def process_products():
    source_name = "products"
    print("Processing silver source: products")

    sc = get_source_config(source_name)
    bronze_table = get_full_table_name(sc["bronze_table"])
    silver_table = get_full_table_name(sc["silver_table"])

    last_wm = get_last_watermark(source_name)

    bronze_df = standardize_column_names(spark.table(bronze_table))

    typed_df = (
        bronze_df
        .select(
            col("product_id"),
            col("product_name"),
            col("category"),
            col("sub_category"),
            col("brand"),
            expr("try_cast(regexp_replace(cost_price, '[$,]', '') as decimal(12,2))").alias("cost_price"),
            expr("try_cast(snapshot_date as date)").alias("snapshot_date")
        )
        .withColumn("selling_price", round(col("cost_price") * lit(1.25), 2).cast("decimal(12,2)"))
        .withColumn("product_status", lit("Active"))
        .filter(col("snapshot_date") > expr(f"date('{last_wm[:10]}')"))
    )

    records_read = typed_df.count()

    valid_df = (
        typed_df
        .filter(
            col("product_id").isNotNull() &
            col("product_name").isNotNull() &
            col("snapshot_date").isNotNull() &
            (col("cost_price") >= 0)
        )
        .withColumn("product_name", initcap(trim(col("product_name"))))
        .withColumn("category", initcap(coalesce(trim(col("category")), lit("Unknown"))))
        .withColumn("sub_category", initcap(coalesce(trim(col("sub_category")), lit("Unknown"))))
        .withColumn("brand", coalesce(trim(col("brand")), lit("Generic")))
        .withColumn("product_status", lit("Active"))
        .dropDuplicates(["product_id"])
        .withColumn("silver_updated_at", current_timestamp())
    )

    reject_df = typed_df.subtract(valid_df.select(typed_df.columns))
    rejected_count = write_rejects(source_name, reject_df, "PRODUCT_VALIDATION_FAILED")

    if valid_df.count() == 0:
        inserted_count = 0

    elif not table_exists(silver_table):
        valid_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(silver_table)
        inserted_count = valid_df.count()

    else:
        delta_tbl = DeltaTable.forName(spark, silver_table)

        delta_tbl.alias("target").merge(
            valid_df.alias("source"),
            "target.product_id = source.product_id"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

        inserted_count = valid_df.count()

    if valid_df.count() > 0:
        max_wm = valid_df.agg(max("snapshot_date")).collect()[0][0]
        update_watermark(source_name, "snapshot_date", max_wm)

    write_ingestion_audit(source_name, sc["silver_table"], records_read, inserted_count, rejected_count)
    print(f"products silver completed | read={records_read}, inserted_or_updated={inserted_count}, rejected={rejected_count}")


# =============================
# ORDERS - INCREMENTAL MERGE
# =============================

def process_orders():
    source_name = "orders"
    print("Processing silver source: orders")

    sc = get_source_config(source_name)
    bronze_table = get_full_table_name(sc["bronze_table"])
    silver_table = get_full_table_name(sc["silver_table"])

    last_wm = get_last_watermark(source_name)

    bronze_df = standardize_column_names(spark.table(bronze_table))

    typed_df = (
        bronze_df
        .select(
            col("order_id"),
            col("customer_id"),
            col("product_id"),
            expr("try_cast(order_date as date)").alias("order_date"),
            expr("try_cast(quantity as int)").alias("quantity"),
            expr("try_cast(regexp_replace(unit_price, '[$,]', '') as decimal(12,2))").alias("unit_price"),
            col("store_code")
        )
        .withColumn("currency_code", lit("INR"))
        .withColumn("sales_channel", lit("Store"))
        .withColumn("order_status", lit("Completed"))
        .withColumn("updated_at", current_timestamp())
        .filter(col("order_date") > expr(f"date('{last_wm[:10]}')"))
    )

    records_read = typed_df.count()

    valid_df = (
        typed_df
        .filter(
            col("order_id").isNotNull() &
            col("customer_id").isNotNull() &
            col("product_id").isNotNull() &
            col("order_date").isNotNull() &
            (col("quantity") > 0) &
            (col("unit_price") >= 0)
        )
        .withColumn("store_code", coalesce(trim(col("store_code")), lit("Unknown")))
        .withColumn("line_amount", round(col("quantity") * col("unit_price"), 2))
        .dropDuplicates(["order_id"])
        .withColumn("silver_created_at", current_timestamp())
    )

    reject_df = typed_df.subtract(valid_df.select(typed_df.columns))
    rejected_count = write_rejects(source_name, reject_df, "ORDER_VALIDATION_FAILED")

    if valid_df.count() == 0:
        inserted_count = 0

    elif not table_exists(silver_table):
        valid_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(silver_table)
        inserted_count = valid_df.count()

    else:
        delta_tbl = DeltaTable.forName(spark, silver_table)

        delta_tbl.alias("target").merge(
            valid_df.alias("source"),
            "target.order_id = source.order_id"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

        inserted_count = valid_df.count()

    if valid_df.count() > 0:
        max_wm = valid_df.agg(max("order_date")).collect()[0][0]
        update_watermark(source_name, "order_date", max_wm)

    write_ingestion_audit(source_name, sc["silver_table"], records_read, inserted_count, rejected_count)
    print(f"orders silver completed | read={records_read}, inserted_or_updated={inserted_count}, rejected={rejected_count}")


# =============================
# EXCHANGE RATES - FLATTEN JSON
# =============================

def process_exchange_rates():
    source_name = "exchange_rates"
    print("Processing silver source: exchange_rates")

    sc = get_source_config(source_name)
    bronze_table = get_full_table_name(sc["bronze_table"])
    silver_table = get_full_table_name(sc["silver_table"])

    last_wm = get_last_watermark(source_name)

    bronze_df = standardize_column_names(spark.table(bronze_table))

    typed_df = (
        bronze_df
        .withColumn("rate_group", explode(col("rate_groups")))
        .withColumn("rate_detail", explode(col("rate_group.rates")))
        .select(
            expr("try_cast(as_of_date as date)").alias("rate_date"),
            col("rate_detail.targetCurrency").alias("currency_code"),
            expr("try_cast(rate_detail.rate as decimal(18,6))").alias("exchange_rate"),
            col("rate_group.region").alias("region")
        )
        .filter(col("rate_date") > expr(f"date('{last_wm[:10]}')"))
    )

    records_read = typed_df.count()

    valid_df = (
        typed_df
        .filter(
            col("rate_date").isNotNull() &
            col("currency_code").isNotNull() &
            col("exchange_rate").isNotNull()
        )
        .dropDuplicates(["rate_date", "currency_code"])
        .withColumn("silver_created_at", current_timestamp())
    )

    reject_df = typed_df.subtract(valid_df.select(typed_df.columns))
    rejected_count = write_rejects(source_name, reject_df, "EXCHANGE_RATE_VALIDATION_FAILED")

    if valid_df.count() == 0:
        inserted_count = 0

    elif not table_exists(silver_table):
        valid_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(silver_table)
        inserted_count = valid_df.count()

    else:
        delta_tbl = DeltaTable.forName(spark, silver_table)

        delta_tbl.alias("target").merge(
            valid_df.alias("source"),
            """
            target.rate_date = source.rate_date
            AND target.currency_code = source.currency_code
            """
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

        inserted_count = valid_df.count()

    if valid_df.count() > 0:
        max_wm = valid_df.agg(max("rate_date")).collect()[0][0]
        update_watermark(source_name, "rate_date", max_wm)

    write_ingestion_audit(source_name, sc["silver_table"], records_read, inserted_count, rejected_count)
    print(f"exchange_rates silver completed | read={records_read}, inserted_or_updated={inserted_count}, rejected={rejected_count}")


# =============================
# EXECUTION
# =============================

process_customers()
process_products()
process_orders()
process_exchange_rates()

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
        "silver",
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

print("SILVER LOAD COMPLETED SUCCESSFULLY")