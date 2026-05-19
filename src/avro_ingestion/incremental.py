from __future__ import annotations

import logging
from dataclasses import dataclass

from .logging_utils import get_logger, log

LOG = get_logger("avro_ingestion.incremental")


@dataclass(frozen=True)
class IncrementalConfig:
    source_path: str
    archive_path: str
    target_table: str
    schema_location: str
    checkpoint_location: str
    max_files_per_trigger: int = 20000
    clean_source_retention: str = "7 days"


def build_stream(spark, config: IncrementalConfig):
    from pyspark.sql.functions import (  # type: ignore[import-not-found]
        current_timestamp,
        input_file_name,
        to_date,
    )

    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "avro")
        .option("cloudFiles.useManagedFileEvents", "true")
        .option("cloudFiles.includeExistingFiles", "false")
        .option("cloudFiles.schemaLocation", config.schema_location)
        .option("cloudFiles.maxFilesPerTrigger", str(config.max_files_per_trigger))
        .option("cloudFiles.cleanSource", "MOVE")
        .option("cloudFiles.cleanSource.moveDestination", config.archive_path)
        .option("cloudFiles.cleanSource.retentionDuration", config.clean_source_retention)
        .option("mergeSchema", "true")
    )

    return (
        reader.load(config.source_path)
        .withColumn("_source_file", input_file_name())
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_ingest_date", to_date(current_timestamp()))
    )


def run(spark, config: IncrementalConfig) -> None:
    log(
        LOG,
        logging.INFO,
        "incremental.start",
        source=config.source_path,
        target=config.target_table,
        max_files=config.max_files_per_trigger,
    )

    df = build_stream(spark, config)

    query = (
        df.writeStream.format("delta")
        .option("checkpointLocation", config.checkpoint_location)
        .option("mergeSchema", "true")
        .partitionBy("_ingest_date")
        .trigger(availableNow=True)
        .toTable(config.target_table)
    )
    query.awaitTermination()

    progress = query.lastProgress or {}
    sources = progress.get("sources") or [{}]
    log(
        LOG,
        logging.INFO,
        "incremental.done",
        rows=progress.get("numInputRows"),
        files_outstanding=sources[0].get("metrics", {}).get("numFilesOutstanding"),
        bytes_outstanding=sources[0].get("metrics", {}).get("numBytesOutstanding"),
    )
