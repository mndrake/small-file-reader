# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 3 - Incremental Auto Loader Stream
# MAGIC One Structured Streaming query per enabled dataset. Each uses
# MAGIC `modifiedAfter = dataset.cutover_ts` so it processes only post-cutover
# MAGIC files; backfill covers everything at-or-before the cutover. Runs with
# MAGIC `Trigger.AvailableNow` and exits cleanly. Scheduled by a file-arrival
# MAGIC trigger on the source root.

# COMMAND ----------
dbutils.widgets.text("source_root", "")
dbutils.widgets.text("archive_root", "")
dbutils.widgets.text("state_root", "")
dbutils.widgets.text("registry_table", "main.bronze._ingestion_datasets")
dbutils.widgets.text("max_files_per_trigger", "20000")
dbutils.widgets.text("clean_source_retention", "7 days")
dbutils.widgets.text("dataset_filter", "")

# COMMAND ----------
from avro_ingestion.incremental import IncrementalConfig, run

raw_filter = dbutils.widgets.get("dataset_filter").strip()
dataset_filter = tuple(
    n.strip() for n in raw_filter.split(",") if n.strip()
) if raw_filter else ()

config = IncrementalConfig(
    source_root=dbutils.widgets.get("source_root"),
    archive_root=dbutils.widgets.get("archive_root"),
    state_root=dbutils.widgets.get("state_root"),
    registry_table_fqn=dbutils.widgets.get("registry_table"),
    max_files_per_trigger=int(dbutils.widgets.get("max_files_per_trigger")),
    clean_source_retention=dbutils.widgets.get("clean_source_retention"),
    dataset_filter=dataset_filter,
)
run(spark, config)
