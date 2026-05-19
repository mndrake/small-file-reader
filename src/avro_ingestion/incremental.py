from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass

from .dataset_registry import DatasetEntry, DeltaDatasetRegistry
from .logging_utils import get_logger, log

LOG = get_logger("avro_ingestion.incremental")


@dataclass(frozen=True)
class IncrementalConfig:
    source_root: str
    archive_root: str
    state_root: str
    registry_table_fqn: str
    max_files_per_trigger: int = 20000
    clean_source_retention: str = "7 days"
    dataset_filter: tuple[str, ...] = ()


def build_stream(spark, dataset: DatasetEntry, config: IncrementalConfig):
    from pyspark.sql.functions import (  # type: ignore[import-not-found]
        current_timestamp,
        input_file_name,
        to_date,
    )

    source_path = dataset.source_path(config.source_root)
    archive_path = dataset.archive_path(config.archive_root)
    schema_location = dataset.state_path(config.state_root, "schema")

    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "avro")
        .option("cloudFiles.useManagedFileEvents", "true")
        # Strict-after the cutover; backfill covers everything at-or-before it.
        .option("modifiedAfter", dataset.modified_after_iso())
        .option("cloudFiles.includeExistingFiles", "true")
        .option("cloudFiles.schemaLocation", schema_location)
        .option("cloudFiles.maxFilesPerTrigger", str(config.max_files_per_trigger))
        .option("cloudFiles.cleanSource", "MOVE")
        .option("cloudFiles.cleanSource.moveDestination", archive_path)
        .option(
            "cloudFiles.cleanSource.retentionDuration", config.clean_source_retention
        )
        .option("mergeSchema", "true")
    )

    return (
        reader.load(source_path)
        .withColumn("_source_file", input_file_name())
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_ingest_date", to_date(current_timestamp()))
    )


def _run_for_dataset(spark, dataset: DatasetEntry, config: IncrementalConfig) -> dict:
    checkpoint_location = dataset.state_path(config.state_root, "checkpoint")
    log(
        LOG,
        logging.INFO,
        "stream.start",
        dataset=dataset.name,
        source=dataset.source_path(config.source_root),
        target=dataset.target_table,
        modified_after=dataset.modified_after_iso(),
        checkpoint=checkpoint_location,
    )

    df = build_stream(spark, dataset, config)
    query = (
        df.writeStream.queryName(f"incremental_{dataset.name}")
        .format("delta")
        .option("checkpointLocation", checkpoint_location)
        .option("mergeSchema", "true")
        .partitionBy("_ingest_date")
        .trigger(availableNow=True)
        .toTable(dataset.target_table)
    )
    query.awaitTermination()

    progress = query.lastProgress or {}
    sources = progress.get("sources") or [{}]
    summary = {
        "dataset": dataset.name,
        "rows": progress.get("numInputRows"),
        "files_outstanding": sources[0].get("metrics", {}).get("numFilesOutstanding"),
        "bytes_outstanding": sources[0].get("metrics", {}).get("numBytesOutstanding"),
    }
    log(LOG, logging.INFO, "stream.done", **summary)
    return summary


def run(spark, config: IncrementalConfig) -> list[dict]:
    registry = DeltaDatasetRegistry(spark, config.registry_table_fqn)
    registry.ensure()
    datasets = registry.list_enabled()
    if config.dataset_filter:
        wanted = set(config.dataset_filter)
        datasets = [d for d in datasets if d.name in wanted]

    log(
        LOG,
        logging.INFO,
        "incremental.start",
        datasets=[d.name for d in datasets],
        max_files_per_trigger=config.max_files_per_trigger,
    )
    if not datasets:
        return []

    # One streaming query per dataset, kicked off in parallel from the driver.
    # `Trigger.AvailableNow` makes each query exit cleanly once drained.
    summaries: list[dict] = []
    with ThreadPoolExecutor(max_workers=len(datasets)) as pool:
        futures = {
            pool.submit(_run_for_dataset, spark, d, config): d.name for d in datasets
        }
        for fut in as_completed(futures):
            summaries.append(fut.result())
    return summaries
