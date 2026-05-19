# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 1 - Parallel Historical Backfill
# MAGIC Iterates every enabled dataset in the registry. For each dataset, reads
# MAGIC Avro partitions in parallel, filtering to files with
# MAGIC `mod_time <= dataset.cutover_ts`. Files newer than the cutover belong to
# MAGIC the incremental loader and are skipped here.

# COMMAND ----------
dbutils.widgets.text("source_root", "")
dbutils.widgets.text("control_table", "main.bronze._ingestion_backfill_log")
dbutils.widgets.text("registry_table", "main.bronze._ingestion_datasets")
dbutils.widgets.text("year_from", "")
dbutils.widgets.text("year_to", "")
dbutils.widgets.text("parallelism", "8")
dbutils.widgets.text("dataset_filter", "")  # comma-separated; empty = all enabled

# COMMAND ----------
from avro_ingestion.backfill import BackfillConfig, run

raw_filter = dbutils.widgets.get("dataset_filter").strip()
dataset_filter = tuple(
    n.strip() for n in raw_filter.split(",") if n.strip()
) if raw_filter else ()

config = BackfillConfig(
    source_root=dbutils.widgets.get("source_root"),
    control_table_fqn=dbutils.widgets.get("control_table"),
    registry_table_fqn=dbutils.widgets.get("registry_table"),
    year_from=dbutils.widgets.get("year_from"),
    year_to=dbutils.widgets.get("year_to"),
    parallelism=int(dbutils.widgets.get("parallelism")),
    dataset_filter=dataset_filter,
)
results = run(spark, config)
dbutils.notebook.exit(f"processed={len(results)}")
