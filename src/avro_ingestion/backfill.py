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
from .dataset_registry import DatasetEntry, DeltaDatasetRegistry
from .logging_utils import get_logger, log
from .partitioner import YearMonth, year_month_range

LOG = get_logger("avro_ingestion.backfill")


@dataclass(frozen=True)
class BackfillConfig:
    source_root: str
    control_table_fqn: str
    registry_table_fqn: str
    year_from: str
    year_to: str
    parallelism: int = 8
    # Optional explicit dataset filter; if empty, all enabled registry entries run.
    dataset_filter: tuple[str, ...] = ()


@dataclass(frozen=True)
class FileInfo:
    path: str
    size_bytes: int
    mod_time_ms: int


@dataclass(frozen=True)
class PartitionResult:
    dataset_name: str
    partition_key: str
    state: str
    file_count: int = 0
    byte_count: int = 0
    error: str | None = None


def filter_files_for_backfill(
    files: list[FileInfo], cutover_epoch_ms: int
) -> list[FileInfo]:
    """Backfill processes files whose `mod_time_ms <= cutover_epoch_ms`.

    The incremental loader picks up everything strictly newer via Spark's
    `modifiedAfter`, so the two are disjoint and exhaustive.
    """
    return [f for f in files if f.mod_time_ms <= cutover_epoch_ms]


def _list_source_files(spark, partition_path: str) -> list[FileInfo]:
    sc = spark.sparkContext
    hadoop_conf = sc._jsc.hadoopConfiguration()
    fs_class = sc._jvm.org.apache.hadoop.fs.FileSystem
    path_class = sc._jvm.org.apache.hadoop.fs.Path
    fs = fs_class.get(path_class(partition_path).toUri(), hadoop_conf)
    out: list[FileInfo] = []
    if not fs.exists(path_class(partition_path)):
        return out
    iterator = fs.listFiles(path_class(partition_path), True)
    while iterator.hasNext():
        status = iterator.next()
        p = status.getPath().toString()
        if p.endswith(".avro"):
            out.append(
                FileInfo(
                    path=p,
                    size_bytes=status.getLen(),
                    mod_time_ms=status.getModificationTime(),
                )
            )
    return out


def _ingest_partition(
    spark,
    control: ControlTable,
    dataset: DatasetEntry,
    ym: YearMonth,
    partition_path: str,
) -> PartitionResult:
    from pyspark.sql.functions import (  # type: ignore[import-not-found]
        current_timestamp,
        input_file_name,
        to_date,
    )

    log(
        LOG,
        logging.INFO,
        "partition.start",
        dataset=dataset.name,
        partition=ym.key,
        path=partition_path,
    )

    files = _list_source_files(spark, partition_path)
    eligible = filter_files_for_backfill(files, dataset.cutover_epoch_ms())
    file_count = len(eligible)
    byte_count = sum(f.size_bytes for f in eligible)

    if file_count == 0:
        control.transition(
            dataset.name,
            ym.key,
            DONE,
            expected_src=RUNNING,
            file_count=0,
            byte_count=0,
        )
        log(
            LOG,
            logging.INFO,
            "partition.empty",
            dataset=dataset.name,
            partition=ym.key,
            listed=len(files),
            post_cutover=len(files) - len(eligible),
        )
        return PartitionResult(dataset.name, ym.key, DONE, 0, 0)

    file_paths = [f.path for f in eligible]
    delete_pred = "_source_file IN (" + ",".join(
        ["'" + p.replace("'", "''") + "'" for p in file_paths]
    ) + ")"
    spark.sql(f"DELETE FROM {dataset.target_table} WHERE {delete_pred}")

    df = (
        spark.read.format("avro")
        .option("mergeSchema", "true")
        .load(file_paths)
        .withColumn("_source_file", input_file_name())
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_ingest_date", to_date(current_timestamp()))
    )
    df.write.format("delta").mode("append").partitionBy("_ingest_date").saveAsTable(
        dataset.target_table
    )

    control.transition(
        dataset.name,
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
        dataset=dataset.name,
        partition=ym.key,
        files=file_count,
        bytes=byte_count,
    )
    return PartitionResult(dataset.name, ym.key, DONE, file_count, byte_count)


def _claim_and_run(
    spark,
    control: ControlTable,
    dataset: DatasetEntry,
    ym: YearMonth,
    partition_path: str,
) -> PartitionResult:
    entry = control.get(dataset.name, ym.key)
    if entry is None:
        return PartitionResult(
            dataset.name, ym.key, "MISSING", error="entry not in control table"
        )
    if entry.state not in (PENDING, FAILED):
        return PartitionResult(dataset.name, ym.key, entry.state)
    control.transition(dataset.name, ym.key, RUNNING, expected_src=entry.state)
    try:
        return _ingest_partition(spark, control, dataset, ym, partition_path)
    except Exception as exc:  # noqa: BLE001
        control.transition(
            dataset.name,
            ym.key,
            FAILED,
            expected_src=RUNNING,
            error_message=str(exc),
        )
        log(
            LOG,
            logging.ERROR,
            "partition.failed",
            dataset=dataset.name,
            partition=ym.key,
            error=str(exc),
            trace=traceback.format_exc(),
        )
        return PartitionResult(dataset.name, ym.key, FAILED, error=str(exc))


def _run_for_dataset(
    spark,
    control: ControlTable,
    dataset: DatasetEntry,
    config: BackfillConfig,
) -> list[PartitionResult]:
    dataset_root = dataset.source_path(config.source_root)
    partitions = year_month_range(config.year_from, config.year_to)
    for ym in partitions:
        control.upsert_pending(
            dataset.name, ym.key, ym.source_subpath(dataset_root)
        )

    todo: list[tuple[YearMonth, str]] = []
    for ym in partitions:
        entry = control.get(dataset.name, ym.key)
        if entry and entry.state in (PENDING, FAILED):
            todo.append((ym, ym.source_subpath(dataset_root)))

    log(
        LOG,
        logging.INFO,
        "dataset.plan",
        dataset=dataset.name,
        total=len(partitions),
        todo=len(todo),
        cutover_ts=dataset.modified_after_iso(),
    )

    results: list[PartitionResult] = []
    with ThreadPoolExecutor(max_workers=max(1, config.parallelism)) as pool:
        futures: dict[Future[PartitionResult], YearMonth] = {
            pool.submit(_claim_and_run, spark, control, dataset, ym, path): ym
            for ym, path in todo
        }
        for fut in as_completed(futures):
            results.append(fut.result())
    return results


def run(spark, config: BackfillConfig) -> list[PartitionResult]:
    registry = DeltaDatasetRegistry(spark, config.registry_table_fqn)
    control = DeltaControlTable(spark, config.control_table_fqn)
    registry.ensure()
    control.ensure()

    datasets = registry.list_enabled()
    if config.dataset_filter:
        wanted = set(config.dataset_filter)
        datasets = [d for d in datasets if d.name in wanted]

    if not datasets:
        log(LOG, logging.WARNING, "backfill.no_datasets")
        return []

    log(
        LOG,
        logging.INFO,
        "backfill.start",
        datasets=[d.name for d in datasets],
        year_from=config.year_from,
        year_to=config.year_to,
        parallelism=config.parallelism,
    )

    all_results: list[PartitionResult] = []
    failed_overall: list[PartitionResult] = []
    for dataset in datasets:
        results = _run_for_dataset(spark, control, dataset, config)
        all_results.extend(results)
        ds_failed = [r for r in results if r.state == FAILED]
        log(
            LOG,
            logging.INFO,
            "dataset.summary",
            dataset=dataset.name,
            processed=len(results),
            failed=len(ds_failed),
        )
        failed_overall.extend(ds_failed)

    log(
        LOG,
        logging.INFO,
        "backfill.summary",
        processed=len(all_results),
        failed=len(failed_overall),
    )
    if failed_overall:
        raise RuntimeError(
            f"backfill completed with {len(failed_overall)} failed partitions; "
            "rerun to retry"
        )
    return all_results
