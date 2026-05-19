# Databricks notebook source
# MAGIC %md
# MAGIC # Register or update a dataset
# MAGIC Writes one row to `[registry_table]`. After this runs, the next backfill,
# MAGIC archive, and incremental job pick up the dataset automatically.
# MAGIC
# MAGIC `cutover_ts` is the boundary: files with `mod_time <= cutover_ts` are
# MAGIC owned by backfill; files with `mod_time > cutover_ts` are owned by the
# MAGIC incremental loader. Pick a `cutover_ts` slightly in the past (the default
# MAGIC `cutover_now(lag=60s)` is safe).

# COMMAND ----------
from datetime import datetime, timedelta, timezone

dbutils.widgets.text("registry_table", "main.bronze._ingestion_datasets")
dbutils.widgets.text("dataset_name", "")
dbutils.widgets.text("source_subpath", "")  # e.g. "events"
dbutils.widgets.text("target_table", "")    # e.g. "main.bronze.events"
dbutils.widgets.text("cutover_ts", "")      # ISO; empty = now() - 60s
dbutils.widgets.dropdown("enabled", "true", ["true", "false"])

# COMMAND ----------
from avro_ingestion.dataset_registry import (
    DatasetEntry,
    DeltaDatasetRegistry,
    cutover_now,
)

raw_cutover = dbutils.widgets.get("cutover_ts").strip()
cutover = (
    datetime.fromisoformat(raw_cutover).replace(tzinfo=timezone.utc)
    if raw_cutover
    else cutover_now(lag=timedelta(seconds=60))
)

entry = DatasetEntry(
    name=dbutils.widgets.get("dataset_name").strip(),
    source_subpath=dbutils.widgets.get("source_subpath").strip(),
    target_table=dbutils.widgets.get("target_table").strip(),
    cutover_ts=cutover,
    enabled=dbutils.widgets.get("enabled").lower() == "true",
)
registry = DeltaDatasetRegistry(spark, dbutils.widgets.get("registry_table"))
registry.ensure()
registry.upsert(entry)
print(f"registered: {entry}")
