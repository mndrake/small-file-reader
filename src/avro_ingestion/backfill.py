from __future__ import annotations

import logging
import traceback
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from dataclasses import dataclass

from .control_table import (
    DONE,
    FAILED,
    PENDING,
    RUNNING,
    ControlTable,
    DeltaControlTable,
)
from .logging_utils import get_logger, log
from .partitioner import YearMonth, year_month_range

LOG = get_logger("avro_ingestion.backfill")


@dataclass(frozen=True)
class BackfillConfig:
    source_root: str
    target_table: str
    control_table_fqn: str
    year_from: str
    year_to: str
    parallelism: int = 8


@dataclass(frozen=True)
class PartitionResult:
    partition_key: str
    state: str
    file_count: int = 0
    byte_count: int = 0
    error: str | None = None


def _list_source_files(spark, partition_path: str) -> list[tuple[str, int]]:
    """Return [(path, size_bytes)] for every Avro file under the partition.

    Uses dbutils.fs.ls recursion via Hadoop FileSystem so it works for
    Volume paths and abfss URIs alike.
    """
    sc = spark.sparkContext
    hadoop_conf = sc._jsc.hadoopConfiguration()
    fs_class = sc._jvm.org.apache.hadoop.fs.FileSystem
    path_class = sc._jvm.org.apache.hadoop.fs.Path
    fs = fs_class.get(path_class(partition_path).toUri(), hadoop_conf)
    out: list[tuple[str, int]] = []
    if not fs.exists(path_class(partition_path)):
        return out
    iterator = fs.listFiles(path_class(partition_path), True)
    while iterator.hasNext():
        status = iterator.next()
        p = status.getPath().toString()
        if p.endswith(".avro"):
            out.append((p, status.getLen()))
    return out


def _ingest_partition(
    spark,
    control: ControlTable,
    ym: YearMonth,
    config: BackfillConfig,
) -> PartitionResult:
    from pyspark.sql.functions import (  # type: ignore[import-not-found]
        current_timestamp,
        input_file_name,
        to_date,
    )

    partition_path = ym.source_subpath(config.source_root)
    log(LOG, logging.INFO, "partition.start", partition=ym.key, path=partition_path)

    files = _list_source_files(spark, partition_path)
    file_count = len(files)
    byte_count = sum(sz for _, sz in files)

    if file_count == 0:
        control.transition(
            ym.key,
            DONE,
            expected_src=RUNNING,
            file_count=0,
            byte_count=0,
        )
        log(LOG, logging.INFO, "partition.empty", partition=ym.key)
        return PartitionResult(ym.key, DONE, 0, 0)

    # Idempotent retry: drop any rows already written for these source files.
    # This is bounded to the partition's file list, so even on a partitioned-
    # by-ingest-date bronze the predicate is selective enough.
    file_paths = [p for p, _ in files]
    delete_pred = "_source_file IN (" + ",".join(
        ["'" + p.replace("'", "''") + "'" for p in file_paths]
    ) + ")"
    spark.sql(f"DELETE FROM {config.target_table} WHERE {delete_pred}")

    df = (
        spark.read.format("avro")
        .option("mergeSchema", "true")
        .load(file_paths)
        .withColumn("_source_file", input_file_name())
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_ingest_date", to_date(current_timestamp()))
    )

    df.write.format("delta").mode("append").partitionBy("_ingest_date").saveAsTable(
        config.target_table
    )

    control.transition(
        ym.key,
        DONE,
        expected_src=RUNNING,
        file_count=file_count,
        byte_count=byte_count,
    )
    log(
        LOG,
        logging.INFO,
        "partition.done",
        partition=ym.key,
        files=file_count,
        bytes=byte_count,
    )
    return PartitionResult(ym.key, DONE, file_count, byte_count)


def _claim_and_run(
    spark,
    control: ControlTable,
    ym: YearMonth,
    config: BackfillConfig,
) -> PartitionResult:
    entry = control.get(ym.key)
    if entry is None:
        return PartitionResult(ym.key, "MISSING", error="entry not in control table")
    if entry.state not in (PENDING, FAILED):
        return PartitionResult(ym.key, entry.state)
    control.transition(ym.key, RUNNING, expected_src=entry.state)
    try:
        return _ingest_partition(spark, control, ym, config)
    except Exception as exc:  # noqa: BLE001 - capture and persist
        msg = f"{exc}\n{traceback.format_exc()}"
        control.transition(ym.key, FAILED, expected_src=RUNNING, error_message=str(exc))
        log(LOG, logging.ERROR, "partition.failed", partition=ym.key, error=str(exc))
        return PartitionResult(ym.key, FAILED, error=msg)


def run(spark, config: BackfillConfig) -> list[PartitionResult]:
    control = DeltaControlTable(spark, config.control_table_fqn)
    control.ensure()

    partitions = year_month_range(config.year_from, config.year_to)
    for ym in partitions:
        control.upsert_pending(ym.key, ym.source_subpath(config.source_root))

    todo = [ym for ym in partitions if (e := control.get(ym.key)) and e.state in (PENDING, FAILED)]
    log(
        LOG,
        logging.INFO,
        "backfill.plan",
        total=len(partitions),
        todo=len(todo),
        parallelism=config.parallelism,
    )

    results: list[PartitionResult] = []
    with ThreadPoolExecutor(max_workers=max(1, config.parallelism)) as pool:
        futures: dict[Future[PartitionResult], YearMonth] = {
            pool.submit(_claim_and_run, spark, control, ym, config): ym for ym in todo
        }
        for fut in as_completed(futures):
            results.append(fut.result())

    failed = [r for r in results if r.state == FAILED]
    log(
        LOG,
        logging.INFO,
        "backfill.summary",
        processed=len(results),
        failed=len(failed),
    )
    if failed:
        raise RuntimeError(
            f"backfill completed with {len(failed)} failed partitions; rerun to retry"
        )
    return results
