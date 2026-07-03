# Databricks notebook source
# MAGIC %run ./config

# COMMAND ----------

from pyspark.sql.types import *
from datetime import datetime
config = get_project_config()

pipeline_run_id = "RUN_" + datetime.now().strftime("%Y%m%d%H%M%S")
batch_id = "BATCH_" + datetime.now().strftime("%Y%m%d%H%M%S")

print("ORCHESTRATOR STARTED")
print("Pipeline Run:", pipeline_run_id)
print("Batch ID:", batch_id)

def write_pipeline_audit(status, error_message=None):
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
            "orchestrator",
            config["run_mode"],
            datetime.now(),
            datetime.now(),
            status,
            error_message,
            datetime.now()
        )],
        schema=audit_schema
    )

    audit_df.write.mode("append").saveAsTable(audit_pipeline_table)
try:
    write_pipeline_audit("STARTED")

    print("Running data_generator...")
    dbutils.notebook.run("./data_generator", 0)

    print("Running bronze...")
    dbutils.notebook.run("./bronze", 0)

    print("Running silver...")
    dbutils.notebook.run("./silver", 0)

    print("Running gold...")
    dbutils.notebook.run("./gold", 0)

    write_pipeline_audit("SUCCESS")

    print("ORCHESTRATOR COMPLETED SUCCESSFULLY")

except Exception as e:
    error_message = str(e)
    write_pipeline_audit("FAILED", error_message)
    print("ORCHESTRATOR FAILED")
    print(error_message)
    raise e