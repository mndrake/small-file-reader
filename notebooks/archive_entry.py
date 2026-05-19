# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 2 - Archive Backfilled Files
# MAGIC For every enabled dataset, moves files with `mod_time <= cutover_ts`
# MAGIC from each DONE partition into the dataset's archive subdirectory and
# MAGIC transitions the control row to ARCHIVED. Post-cutover files stay in
# MAGIC place and are archived by the incremental loader's `cleanSource=MOVE`.

# COMMAND ----------
dbutils.widgets.text("source_root", "")
dbutils.widgets.text("archive_root", "")
dbutils.widgets.text("control_table", "main.bronze._ingestion_backfill_log")
dbutils.widgets.text("registry_table", "main.bronze._ingestion_datasets")
dbutils.widgets.dropdown("dry_run", "false", ["true", "false"])
dbutils.widgets.text("dataset_filter", "")

# COMMAND ----------
from avro_ingestion.archive import ArchiveConfig, run

raw_filter = dbutils.widgets.get("dataset_filter").strip()
dataset_filter = tuple(
    n.strip() for n in raw_filter.split(",") if n.strip()
) if raw_filter else ()

config = ArchiveConfig(
    source_root=dbutils.widgets.get("source_root"),
    archive_root=dbutils.widgets.get("archive_root"),
    control_table_fqn=dbutils.widgets.get("control_table"),
    registry_table_fqn=dbutils.widgets.get("registry_table"),
    dry_run=dbutils.widgets.get("dry_run").lower() == "true",
    dataset_filter=dataset_filter,
)
run(spark, dbutils, config)
