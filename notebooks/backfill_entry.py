# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 1 - Parallel Historical Backfill
# MAGIC Reads Avro partitions from `source_root/year=YYYY/month=MM/` in parallel,
# MAGIC writes to a bronze Delta table, and tracks state in a control table.

# COMMAND ----------
dbutils.widgets.text("source_root", "")
dbutils.widgets.text("target_table", "main.bronze.avro_raw")
dbutils.widgets.text("control_table", "main.bronze._ingestion_backfill_log")
dbutils.widgets.text("year_from", "")
dbutils.widgets.text("year_to", "")
dbutils.widgets.text("parallelism", "8")

# COMMAND ----------
from avro_ingestion.backfill import BackfillConfig, run

config = BackfillConfig(
    source_root=dbutils.widgets.get("source_root"),
    target_table=dbutils.widgets.get("target_table"),
    control_table_fqn=dbutils.widgets.get("control_table"),
    year_from=dbutils.widgets.get("year_from"),
    year_to=dbutils.widgets.get("year_to"),
    parallelism=int(dbutils.widgets.get("parallelism")),
)
results = run(spark, config)
dbutils.notebook.exit(f"processed={len(results)}")
