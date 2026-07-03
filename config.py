# Databricks notebook source
from pyspark.sql.functions import current_timestamp

PROJECT_CONFIG = {
    "project_name": "Enterprise Retail Analytics Platform on Azure",
    "catalog": "retail_capstone",
    "schema": "retail_dw",
    "volume": "retail_project",

    "run_mode": "daily_incremental",

    "storage": {
        "base_path": "/Volumes/retail_capstone/retail_dw/retail_project",
        "landing_path": "/Volumes/retail_capstone/retail_dw/retail_project/landing",
        "bronze_path": "/Volumes/retail_capstone/retail_dw/retail_project/bronze",
        "silver_path": "/Volumes/retail_capstone/retail_dw/retail_project/silver",
        "gold_path": "/Volumes/retail_capstone/retail_dw/retail_project/gold",
        "reject_path": "/Volumes/retail_capstone/retail_dw/retail_project/rejects"
    },

    "audit": {
        "pipeline_table": "audit_pipeline",
        "ingestion_table": "audit_ingestion"
    },

    "watermark": {
        "table": "watermark_control"
    },

    "sources": {
        "orders": {
            "source_name": "orders",
            "file_format": "csv",
            "load_type": "incremental",
            "landing_path": "/Volumes/retail_capstone/retail_dw/retail_project/landing/orders",
            "bronze_table": "bronze_orders",
            "silver_table": "silver_orders",
            "reject_table": "reject_orders",
            "primary_key": ["order_id"],
            "watermark_column": "order_date"
        },

        "products": {
            "source_name": "products",
            "file_format": "csv",
            "load_type": "weekly_full_snapshot",
            "landing_path": "/Volumes/retail_capstone/retail_dw/retail_project/landing/products",
            "bronze_table": "bronze_products",
            "silver_table": "silver_products",
            "reject_table": "reject_products",
            "primary_key": ["product_id"],
            "merge_type": "type_1",
            "watermark_column": "snapshot_date"
        },

        "customers": {
            "source_name": "customers",
            "file_format": "csv",
            "load_type": "incremental",
            "landing_path": "/Volumes/retail_capstone/retail_dw/retail_project/landing/customers",
            "bronze_table": "bronze_customers",
            "silver_table": "silver_customers",
            "reject_table": "reject_customers",
            "primary_key": ["customer_id"],
            "merge_type": "scd_type_2",
            "watermark_column": "updated_at"
        },

        "exchange_rates": {
            "source_name": "exchange_rates",
            "file_format": "json",
            "load_type": "incremental",
            "landing_path": "/Volumes/retail_capstone/retail_dw/retail_project/landing/exchange_rates",
            "bronze_table": "bronze_exchange_rates",
            "silver_table": "silver_exchange_rates",
            "reject_table": "reject_exchange_rates",
            "primary_key": ["rate_date", "currency_code"],
            "watermark_column": "rate_date"
        }
    },

    "gold": {
        "dim_customer": "dim_customer",
        "dim_product": "dim_product",
        "dim_date": "dim_date",
        "fact_sales": "fact_sales",
        "agg_daily_sales": "agg_daily_sales",
        "agg_category_sales": "agg_category_sales"
    }
}

spark.sql(f"CREATE CATALOG IF NOT EXISTS {PROJECT_CONFIG['catalog']}")
spark.sql(f"USE CATALOG {PROJECT_CONFIG['catalog']}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {PROJECT_CONFIG['schema']}")
spark.sql(f"USE SCHEMA {PROJECT_CONFIG['schema']}")

spark.sql(f"""
CREATE VOLUME IF NOT EXISTS {PROJECT_CONFIG['catalog']}.{PROJECT_CONFIG['schema']}.{PROJECT_CONFIG['volume']}
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {PROJECT_CONFIG['audit']['pipeline_table']} (
    pipeline_run_id STRING,
    batch_id STRING,
    pipeline_name STRING,
    run_mode STRING,
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    status STRING,
    error_message STRING,
    created_at TIMESTAMP
)
USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {PROJECT_CONFIG['audit']['ingestion_table']} (
    pipeline_run_id STRING,
    batch_id STRING,
    source_name STRING,
    layer_name STRING,
    table_name STRING,
    file_path STRING,
    records_read BIGINT,
    records_inserted BIGINT,
    records_rejected BIGINT,
    load_status STRING,
    error_message STRING,
    created_at TIMESTAMP
)
USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {PROJECT_CONFIG['watermark']['table']} (
    source_name STRING,
    watermark_column STRING,
    last_watermark_value STRING,
    last_successful_run TIMESTAMP,
    updated_at TIMESTAMP
)
USING DELTA
""")

from pyspark.sql.types import StructType, StructField, StringType, TimestampType

watermark_schema = StructType([
    StructField("source_name", StringType(), False),
    StructField("watermark_column", StringType(), False),
    StructField("last_watermark_value", StringType(), True),
    StructField("last_successful_run", TimestampType(), True),
    StructField("updated_at", TimestampType(), True)
])

watermark_rows = []

for source_name, source_config in PROJECT_CONFIG["sources"].items():
    watermark_rows.append((
        source_name,
        source_config["watermark_column"],
        "1900-01-01 00:00:00",
        None,
        None
    ))

watermark_df = spark.createDataFrame(
    watermark_rows,
    schema=watermark_schema
)

watermark_df.createOrReplaceTempView("watermark_seed")

spark.sql(f"""
MERGE INTO {PROJECT_CONFIG['watermark']['table']} target
USING watermark_seed source
ON target.source_name = source.source_name

WHEN NOT MATCHED THEN
INSERT (
    source_name,
    watermark_column,
    last_watermark_value,
    last_successful_run,
    updated_at
)
VALUES (
    source.source_name,
    source.watermark_column,
    source.last_watermark_value,
    source.last_successful_run,
    current_timestamp()
)
""")

for source_name, source_config in PROJECT_CONFIG["sources"].items():
    reject_table = source_config["reject_table"]

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {reject_table} (
        source_name STRING,
        reject_reason STRING,
        raw_record STRING,
        pipeline_run_id STRING,
        batch_id STRING,
        rejected_at TIMESTAMP
    )
    USING DELTA
    """)

def get_project_config():
    return PROJECT_CONFIG


def get_source_config(source_name):
    if source_name not in PROJECT_CONFIG["sources"]:
        raise ValueError(f"Invalid source name: {source_name}")

    return PROJECT_CONFIG["sources"][source_name]


def get_full_table_name(table_name):
    return f"{PROJECT_CONFIG['catalog']}.{PROJECT_CONFIG['schema']}.{table_name}"


def get_storage_path(path_key):
    if path_key not in PROJECT_CONFIG["storage"]:
        raise ValueError(f"Invalid storage path key: {path_key}")

    return PROJECT_CONFIG["storage"][path_key]


def get_audit_table(table_type):
    if table_type not in PROJECT_CONFIG["audit"]:
        raise ValueError(f"Invalid audit table type: {table_type}")

    return PROJECT_CONFIG["audit"][table_type]


def get_watermark_table():
    return PROJECT_CONFIG["watermark"]["table"]


def get_gold_table(table_key):
    if table_key not in PROJECT_CONFIG["gold"]:
        raise ValueError(f"Invalid gold table key: {table_key}")

    return PROJECT_CONFIG["gold"][table_key]

print("CONFIG NOTEBOOK EXECUTED SUCCESSFULLY")
print(f"Project       : {PROJECT_CONFIG['project_name']}")
print(f"Catalog       : {PROJECT_CONFIG['catalog']}")
print(f"Schema        : {PROJECT_CONFIG['schema']}")
print(f"Volume        : {PROJECT_CONFIG['volume']}")
print(f"Base Path     : {PROJECT_CONFIG['storage']['base_path']}")
print(f"Sources       : {list(PROJECT_CONFIG['sources'].keys())}")
print(f"Audit Tables  : {PROJECT_CONFIG['audit']}")
print(f"Watermark     : {PROJECT_CONFIG['watermark']['table']}")