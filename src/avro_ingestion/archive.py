from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Iterable, Protocol

from .control_table import ARCHIVED, DONE, ControlTable, DeltaControlTable
from .logging_utils import get_logger, log

LOG = get_logger("avro_ingestion.archive")


@dataclass(frozen=True)
class ArchiveConfig:
    source_root: str
    archive_root: str
    control_table_fqn: str
    dry_run: bool = False


@dataclass(frozen=True)
class MovePlan:
    source: str
    destination: str


class FileMover(Protocol):
    """Filesystem ops for archive moves; injected so tests can fake them."""

    def list_files(self, path: str) -> list[str]: ...

    def mkdirs(self, path: str) -> None: ...

    def move(self, src: str, dst: str) -> None: ...

    def exists(self, path: str) -> bool: ...


class DbutilsFileMover:
    """Production mover backed by dbutils.fs."""

    def __init__(self, dbutils) -> None:
        self._db = dbutils

    def list_files(self, path: str) -> list[str]:
        out: list[str] = []
        stack = [path]
        while stack:
            cur = stack.pop()
            try:
                entries = self._db.fs.ls(cur)
            except Exception:  # noqa: BLE001 - missing dir is fine
                continue
            for e in entries:
                if e.isDir():
                    stack.append(e.path)
                elif e.path.endswith(".avro"):
                    out.append(e.path)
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


def plan_moves(
    source_files: Iterable[str],
    source_root: str,
    archive_root: str,
) -> list[MovePlan]:
    """Compute (source -> archive) destination preserving relative subpath.

    Cross-container moves are rejected at config time; here we just map paths.
    """
    src_root = source_root.rstrip("/") + "/"
    archive = archive_root.rstrip("/") + "/"
    plans: list[MovePlan] = []
    for sf in source_files:
        if not sf.startswith(src_root):
            raise ValueError(
                f"file {sf!r} does not live under source root {source_root!r}"
            )
        rel = sf[len(src_root):]
        plans.append(MovePlan(source=sf, destination=archive + rel))
    return plans


def _ensure_same_container(source_root: str, archive_root: str) -> None:
    """ADLS Gen2 / abfss URIs must share scheme+container; Volume paths share root."""
    if source_root.startswith("abfss://") or archive_root.startswith("abfss://"):
        src_auth = source_root.split("/", 3)[2] if source_root.startswith("abfss://") else ""
        arc_auth = archive_root.split("/", 3)[2] if archive_root.startswith("abfss://") else ""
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
    *,
    dry_run: bool,
) -> tuple[list[MovePlan], int]:
    files = mover.list_files(partition_source)
    plans = plan_moves(files, source_root, archive_root)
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


def run(spark, dbutils, config: ArchiveConfig) -> None:
    _ensure_same_container(config.source_root, config.archive_root)
    control: ControlTable = DeltaControlTable(spark, config.control_table_fqn)
    control.ensure()
    mover = DbutilsFileMover(dbutils)

    candidates = control.in_state(DONE)
    log(
        LOG,
        logging.INFO,
        "archive.plan",
        candidates=len(candidates),
        dry_run=config.dry_run,
    )
    for entry in candidates:
        log(
            LOG,
            logging.INFO,
            "archive.partition.start",
            partition=entry.partition_key,
            source=entry.source_path,
        )
        plans, moved = archive_partition(
            mover,
            entry.source_path,
            config.source_root,
            config.archive_root,
            dry_run=config.dry_run,
        )
        if config.dry_run:
            log(
                LOG,
                logging.INFO,
                "archive.partition.dryrun",
                partition=entry.partition_key,
                files=len(plans),
            )
            continue
        control.transition(entry.partition_key, ARCHIVED, expected_src=DONE)
        log(
            LOG,
            logging.INFO,
            "archive.partition.done",
            partition=entry.partition_key,
            files=moved,
        )
