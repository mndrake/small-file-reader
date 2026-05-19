from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Protocol


@dataclass(frozen=True)
class DatasetEntry:
    name: str
    source_subpath: str
    target_table: str
    cutover_ts: datetime
    enabled: bool = True

    def __post_init__(self) -> None:
        if not self.name or "/" in self.name:
            raise ValueError(f"invalid dataset name: {self.name!r}")
        if not self.source_subpath:
            raise ValueError("source_subpath is required")
        if "." not in self.target_table:
            raise ValueError(
                f"target_table must be catalog.schema.table: {self.target_table!r}"
            )

    @property
    def cutover_utc(self) -> datetime:
        if self.cutover_ts.tzinfo is None:
            return self.cutover_ts.replace(tzinfo=timezone.utc)
        return self.cutover_ts.astimezone(timezone.utc)

    def cutover_epoch_ms(self) -> int:
        """Cutover as epoch milliseconds for in-process file mod-time comparison.

        Backfill processes files with `mod_time <= cutover_epoch_ms()`.
        """
        return int(self.cutover_utc.timestamp() * 1000)

    def modified_after_iso(self) -> str:
        """ISO timestamp for Spark's `modifiedAfter` (strict-after, second precision).

        Files with `mod_time > cutover_ts` are picked up by the incremental
        stream. A file exactly at `cutover_ts` belongs to the backfill — there
        is no gap and no overlap.
        """
        return self.cutover_utc.strftime("%Y-%m-%dT%H:%M:%S")

    def source_path(self, source_root: str) -> str:
        return source_root.rstrip("/") + "/" + self.source_subpath.strip("/")

    def archive_path(self, archive_root: str) -> str:
        return archive_root.rstrip("/") + "/" + self.source_subpath.strip("/")

    def state_path(self, state_root: str, kind: str) -> str:
        return (
            state_root.rstrip("/")
            + "/"
            + self.source_subpath.strip("/")
            + "/"
            + kind
        )

    def with_enabled(self, enabled: bool) -> "DatasetEntry":
        return replace(self, enabled=enabled)


class DatasetRegistry(Protocol):
    def ensure(self) -> None: ...

    def upsert(self, entry: DatasetEntry) -> None: ...

    def get(self, name: str) -> DatasetEntry | None: ...

    def list_enabled(self) -> list[DatasetEntry]: ...


class InMemoryDatasetRegistry:
    def __init__(self) -> None:
        self._rows: dict[str, DatasetEntry] = {}

    def ensure(self) -> None:
        return None

    def upsert(self, entry: DatasetEntry) -> None:
        self._rows[entry.name] = entry

    def get(self, name: str) -> DatasetEntry | None:
        return self._rows.get(name)

    def list_enabled(self) -> list[DatasetEntry]:
        return sorted(
            (e for e in self._rows.values() if e.enabled),
            key=lambda e: e.name,
        )


class DeltaDatasetRegistry:
    def __init__(self, spark, table_fqn: str) -> None:
        self._spark = spark
        self._fqn = table_fqn

    def ensure(self) -> None:
        self._spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {self._fqn} (
              dataset_name   STRING    NOT NULL,
              source_subpath STRING    NOT NULL,
              target_table   STRING    NOT NULL,
              cutover_ts     TIMESTAMP NOT NULL,
              enabled        BOOLEAN   NOT NULL,
              updated_at     TIMESTAMP
            ) USING DELTA
            """
        )

    def upsert(self, entry: DatasetEntry) -> None:
        cutover_iso = entry.cutover_utc.strftime("%Y-%m-%d %H:%M:%S")
        self._spark.sql(
            f"""
            MERGE INTO {self._fqn} t
            USING (SELECT
                     '{_esc(entry.name)}'           AS dataset_name,
                     '{_esc(entry.source_subpath)}' AS source_subpath,
                     '{_esc(entry.target_table)}'   AS target_table,
                     TIMESTAMP'{cutover_iso}'       AS cutover_ts,
                     {"TRUE" if entry.enabled else "FALSE"} AS enabled
                  ) s
            ON t.dataset_name = s.dataset_name
            WHEN MATCHED THEN UPDATE SET
              source_subpath = s.source_subpath,
              target_table   = s.target_table,
              cutover_ts     = s.cutover_ts,
              enabled        = s.enabled,
              updated_at     = current_timestamp()
            WHEN NOT MATCHED THEN INSERT
              (dataset_name, source_subpath, target_table,
               cutover_ts, enabled, updated_at)
              VALUES
              (s.dataset_name, s.source_subpath, s.target_table,
               s.cutover_ts, s.enabled, current_timestamp())
            """
        )

    def get(self, name: str) -> DatasetEntry | None:
        rows = self._spark.sql(
            f"""
            SELECT dataset_name, source_subpath, target_table, cutover_ts, enabled
              FROM {self._fqn}
             WHERE dataset_name = '{_esc(name)}'
            """
        ).collect()
        if not rows:
            return None
        return _row_to_entry(rows[0])

    def list_enabled(self) -> list[DatasetEntry]:
        rows = self._spark.sql(
            f"""
            SELECT dataset_name, source_subpath, target_table, cutover_ts, enabled
              FROM {self._fqn}
             WHERE enabled = TRUE
             ORDER BY dataset_name
            """
        ).collect()
        return [_row_to_entry(r) for r in rows]


def _row_to_entry(row) -> DatasetEntry:
    cutover = row["cutover_ts"]
    if cutover.tzinfo is None:
        cutover = cutover.replace(tzinfo=timezone.utc)
    return DatasetEntry(
        name=row["dataset_name"],
        source_subpath=row["source_subpath"],
        target_table=row["target_table"],
        cutover_ts=cutover,
        enabled=bool(row["enabled"]),
    )


def _esc(s: str) -> str:
    return s.replace("'", "''")


def cutover_now(*, lag: timedelta = timedelta(0)) -> datetime:
    """Convenience for registering a dataset at "now - lag" with second precision.

    A small `lag` (e.g. 60s) ensures all files already on disk have a
    `mod_time` strictly less than the cutover, so they all flow through
    backfill and none fall into the incremental window prematurely.
    """
    now = datetime.now(tz=timezone.utc) - lag
    return now.replace(microsecond=0)
