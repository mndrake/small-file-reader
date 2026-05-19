# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 2 - Archive Backfilled Files
# MAGIC Moves files for partitions in `DONE` state to the archive root within the
# MAGIC same Volume / container, then marks them `ARCHIVED` atomically per partition.

# COMMAND ----------
dbutils.widgets.text("source_root", "")
dbutils.widgets.text("archive_root", "")
dbutils.widgets.text("control_table", "main.bronze._ingestion_backfill_log")
dbutils.widgets.dropdown("dry_run", "false", ["true", "false"])

# COMMAND ----------
from avro_ingestion.archive import ArchiveConfig, run

config = ArchiveConfig(
    source_root=dbutils.widgets.get("source_root"),
    archive_root=dbutils.widgets.get("archive_root"),
    control_table_fqn=dbutils.widgets.get("control_table"),
    dry_run=dbutils.widgets.get("dry_run").lower() == "true",
)
run(spark, dbutils, config)
