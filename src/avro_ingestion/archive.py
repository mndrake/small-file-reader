from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Iterable, Protocol

from .control_table import ARCHIVED, DONE, ControlTable, DeltaControlTable
from .dataset_registry import DatasetEntry, DeltaDatasetRegistry
from .logging_utils import get_logger, log

LOG = get_logger("avro_ingestion.archive")


@dataclass(frozen=True)
class ArchiveConfig:
    source_root: str
    archive_root: str
    control_table_fqn: str
    registry_table_fqn: str
    dry_run: bool = False
    dataset_filter: tuple[str, ...] = ()


@dataclass(frozen=True)
class FileToArchive:
    path: str
    mod_time_ms: int


@dataclass(frozen=True)
class MovePlan:
    source: str
    destination: str


class FileMover(Protocol):
    def list_files(self, path: str) -> list[FileToArchive]: ...

    def mkdirs(self, path: str) -> None: ...

    def move(self, src: str, dst: str) -> None: ...

    def exists(self, path: str) -> bool: ...


class DbutilsFileMover:
    """Production mover. List walks the FS via Hadoop so it can carry mod-time."""

    def __init__(self, spark, dbutils) -> None:
        self._spark = spark
        self._db = dbutils

    def list_files(self, path: str) -> list[FileToArchive]:
        sc = self._spark.sparkContext
        hadoop_conf = sc._jsc.hadoopConfiguration()
        fs_class = sc._jvm.org.apache.hadoop.fs.FileSystem
        path_class = sc._jvm.org.apache.hadoop.fs.Path
        fs = fs_class.get(path_class(path).toUri(), hadoop_conf)
        out: list[FileToArchive] = []
        if not fs.exists(path_class(path)):
            return out
        iterator = fs.listFiles(path_class(path), True)
        while iterator.hasNext():
            status = iterator.next()
            p = status.getPath().toString()
            if p.endswith(".avro"):
                out.append(
                    FileToArchive(path=p, mod_time_ms=status.getModificationTime())
                )
        return out

    def mkdirs(self, path: str) -> None:
        self._db.fs.mkdirs(path)

    def move(self, src: str, dst: str) -> None:
        self._db.fs.mv(src, dst, recurse=False)

    def exists(self, path: str) -> bool:
        try:
            self._db.fs.ls(path)
            return True
        except Exception:  # noqa: BLE001
            return False


def filter_files_for_archive(
    files: Iterable[FileToArchive], cutover_epoch_ms: int
) -> list[FileToArchive]:
    """Only backfill-era files (`mod_time <= cutover`) belong to Phase 2.

    Post-cutover files are owned by the incremental loader, which archives
    them itself via `cloudFiles.cleanSource = MOVE`.
    """
    return [f for f in files if f.mod_time_ms <= cutover_epoch_ms]


def plan_moves(
    source_files: Iterable[FileToArchive | str],
    source_root: str,
    archive_root: str,
) -> list[MovePlan]:
    src_root = source_root.rstrip("/") + "/"
    archive = archive_root.rstrip("/") + "/"
    plans: list[MovePlan] = []
    for sf in source_files:
        path = sf.path if isinstance(sf, FileToArchive) else sf
        if not path.startswith(src_root):
            raise ValueError(
                f"file {path!r} does not live under source root {source_root!r}"
            )
        rel = path[len(src_root):]
        plans.append(MovePlan(source=path, destination=archive + rel))
    return plans


def _ensure_same_container(source_root: str, archive_root: str) -> None:
    if source_root.startswith("abfss://") or archive_root.startswith("abfss://"):
        src_auth = (
            source_root.split("/", 3)[2] if source_root.startswith("abfss://") else ""
        )
        arc_auth = (
            archive_root.split("/", 3)[2]
            if archive_root.startswith("abfss://")
            else ""
        )
        if src_auth != arc_auth:
            raise ValueError(
                "source and archive must be in the same container "
                f"(got {src_auth!r} vs {arc_auth!r})"
            )
    if source_root.startswith("/Volumes/") or archive_root.startswith("/Volumes/"):
        s_parts = source_root.strip("/").split("/")[:4]
        a_parts = archive_root.strip("/").split("/")[:4]
        if s_parts != a_parts:
            raise ValueError(
                "source and archive must be in the same Volume "
                f"(got {'/'.join(s_parts)!r} vs {'/'.join(a_parts)!r})"
            )


def archive_partition(
    mover: FileMover,
    partition_source: str,
    source_root: str,
    archive_root: str,
    cutover_epoch_ms: int,
    *,
    dry_run: bool,
) -> tuple[list[MovePlan], int]:
    files = mover.list_files(partition_source)
    eligible = filter_files_for_archive(files, cutover_epoch_ms)
    plans = plan_moves(eligible, source_root, archive_root)
    if dry_run:
        for p in plans:
            log(
                LOG,
                logging.INFO,
                "archive.dryrun",
                source=p.source,
                destination=p.destination,
            )
        return plans, 0

    dest_dirs: set[str] = set()
    for p in plans:
        parent = p.destination.rsplit("/", 1)[0]
        if parent not in dest_dirs:
            mover.mkdirs(parent)
            dest_dirs.add(parent)
    moved = 0
    for p in plans:
        mover.move(p.source, p.destination)
        moved += 1
    return plans, moved


def _run_for_dataset(
    mover: FileMover,
    control: ControlTable,
    dataset: DatasetEntry,
    config: ArchiveConfig,
) -> None:
    dataset_source_root = dataset.source_path(config.source_root)
    dataset_archive_root = dataset.archive_path(config.archive_root)
    _ensure_same_container(dataset_source_root, dataset_archive_root)

    candidates = control.in_state(DONE, dataset_name=dataset.name)
    log(
        LOG,
        logging.INFO,
        "dataset.archive.plan",
        dataset=dataset.name,
        candidates=len(candidates),
        dry_run=config.dry_run,
    )
    cutover_ms = dataset.cutover_epoch_ms()
    for entry in candidates:
        log(
            LOG,
            logging.INFO,
            "archive.partition.start",
            dataset=dataset.name,
            partition=entry.partition_key,
            source=entry.source_path,
        )
        plans, moved = archive_partition(
            mover,
            entry.source_path,
            dataset_source_root,
            dataset_archive_root,
            cutover_ms,
            dry_run=config.dry_run,
        )
        if config.dry_run:
            log(
                LOG,
                logging.INFO,
                "archive.partition.dryrun",
                dataset=dataset.name,
                partition=entry.partition_key,
                files=len(plans),
            )
            continue
        control.transition(
            dataset.name, entry.partition_key, ARCHIVED, expected_src=DONE
        )
        log(
            LOG,
            logging.INFO,
            "archive.partition.done",
            dataset=dataset.name,
            partition=entry.partition_key,
            files=moved,
        )


def run(spark, dbutils, config: ArchiveConfig) -> None:
    registry = DeltaDatasetRegistry(spark, config.registry_table_fqn)
    control = DeltaControlTable(spark, config.control_table_fqn)
    registry.ensure()
    control.ensure()
    mover = DbutilsFileMover(spark, dbutils)

    datasets = registry.list_enabled()
    if config.dataset_filter:
        wanted = set(config.dataset_filter)
        datasets = [d for d in datasets if d.name in wanted]

    log(
        LOG,
        logging.INFO,
        "archive.start",
        datasets=[d.name for d in datasets],
        dry_run=config.dry_run,
    )
    for dataset in datasets:
        _run_for_dataset(mover, control, dataset, config)
