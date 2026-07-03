# Databricks notebook source
# MAGIC %run ./config

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime
config = get_project_config()

pipeline_run_id = "RUN_" + datetime.now().strftime("%Y%m%d%H%M%S")
batch_id = "BATCH_" + datetime.now().strftime("%Y%m%d%H%M%S")

print("BRONZE LOAD STARTED")
print("Pipeline Run:", pipeline_run_id)
print("Batch ID:", batch_id)

def read_landing_data(source_config):
    source_name = source_config["source_name"]
    file_format = source_config["file_format"]
    landing_path = source_config["landing_path"]

    if file_format == "csv":
        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(landing_path)
        )

    elif file_format == "json":
        df = (
            spark.read
            .option("multiLine", True)
            .json(landing_path)
        )

    else:
        raise ValueError(f"Unsupported file format: {file_format}")

    if file_format == "csv":
        for column_name in df.columns:
            df = df.withColumn(column_name, col(column_name).cast("string"))

    df = (
        df
        .withColumn("source_name", lit(source_name))
        .withColumn("source_file_path", col("_metadata.file_path").cast("string"))
        .withColumn("pipeline_run_id", lit(pipeline_run_id))
        .withColumn("batch_id", lit(batch_id))
        .withColumn("bronze_ingestion_timestamp", current_timestamp())
    )
    return df

def write_bronze_table(source_name, bronze_df, source_config):
    bronze_table = get_full_table_name(source_config["bronze_table"])
    records_read = bronze_df.count()

    (
        bronze_df
        .write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(bronze_table)
    )

    audit_ingestion_table = get_full_table_name(config["audit"]["ingestion_table"])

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
        [
            (
                pipeline_run_id,
                batch_id,
                source_name,
                "bronze",
                source_config["bronze_table"],
                source_config["landing_path"],
                records_read,
                records_read,
                0,
                "SUCCESS",
                None,
                datetime.now()
            )
        ],
        schema=audit_schema
    )

    audit_df.write.mode("append").saveAsTable(audit_ingestion_table)

    print(f"{source_name} bronze completed | records: {records_read}")

for source_name, source_config in config["sources"].items():
    bronze_df = read_landing_data(source_config)
    write_bronze_table(source_name, bronze_df, source_config)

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
    [
        (
            pipeline_run_id,
            batch_id,
            "bronze",
            config["run_mode"],
            datetime.now(),
            datetime.now(),
            "SUCCESS",
            None,
            datetime.now()
        )
    ],
    schema=audit_schema
)

audit_df.write.mode("append").saveAsTable(audit_pipeline_table)

print("BRONZE LOAD COMPLETED SUCCESSFULLY")