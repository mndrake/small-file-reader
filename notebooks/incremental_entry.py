# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 3 - Incremental Auto Loader Stream
# MAGIC Structured Streaming with managed file events + `Trigger.AvailableNow`.
# MAGIC Scheduled by a file-arrival trigger on the source Volume.

# COMMAND ----------
dbutils.widgets.text("source_path", "")
dbutils.widgets.text("archive_path", "")
dbutils.widgets.text("target_table", "main.bronze.avro_raw")
dbutils.widgets.text("schema_location", "")
dbutils.widgets.text("checkpoint_location", "")
dbutils.widgets.text("max_files_per_trigger", "20000")
dbutils.widgets.text("clean_source_retention", "7 days")

# COMMAND ----------
from avro_ingestion.incremental import IncrementalConfig, run

config = IncrementalConfig(
    source_path=dbutils.widgets.get("source_path"),
    archive_path=dbutils.widgets.get("archive_path"),
    target_table=dbutils.widgets.get("target_table"),
    schema_location=dbutils.widgets.get("schema_location"),
    checkpoint_location=dbutils.widgets.get("checkpoint_location"),
    max_files_per_trigger=int(dbutils.widgets.get("max_files_per_trigger")),
    clean_source_retention=dbutils.widgets.get("clean_source_retention"),
)
run(spark, config)
