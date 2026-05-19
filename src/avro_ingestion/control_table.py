from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

PENDING = "PENDING"
RUNNING = "RUNNING"
DONE = "DONE"
FAILED = "FAILED"
ARCHIVED = "ARCHIVED"

ALL_STATES = (PENDING, RUNNING, DONE, FAILED, ARCHIVED)

_VALID_TRANSITIONS: dict[str, frozenset[str]] = {
    PENDING: frozenset({RUNNING, FAILED}),
    RUNNING: frozenset({DONE, FAILED}),
    DONE: frozenset({ARCHIVED, RUNNING}),
    FAILED: frozenset({RUNNING}),
    ARCHIVED: frozenset(),
}


def is_valid_transition(src: str, dst: str) -> bool:
    if src not in ALL_STATES or dst not in ALL_STATES:
        return False
    return dst in _VALID_TRANSITIONS[src]


def assert_transition(src: str, dst: str) -> None:
    if not is_valid_transition(src, dst):
        raise ValueError(f"invalid state transition: {src} -> {dst}")


@dataclass(frozen=True)
class PartitionEntry:
    partition_key: str
    source_path: str
    state: str
    file_count: int | None = None
    byte_count: int | None = None
    error_message: str | None = None


class ControlTable(Protocol):
    """State store for backfill partitions.

    Production implementation backs onto a Delta table; tests pass an
    in-memory fake. Both implementations must enforce the state machine.
    """

    def ensure(self) -> None: ...

    def upsert_pending(self, partition_key: str, source_path: str) -> None: ...

    def get(self, partition_key: str) -> PartitionEntry | None: ...

    def transition(
        self,
        partition_key: str,
        dst: str,
        *,
        expected_src: str | None = None,
        file_count: int | None = None,
        byte_count: int | None = None,
        error_message: str | None = None,
    ) -> None: ...

    def pending_or_failed(self) -> list[PartitionEntry]: ...

    def in_state(self, state: str) -> list[PartitionEntry]: ...


class InMemoryControlTable:
    """Reference implementation backing on a dict; used by tests."""

    def __init__(self) -> None:
        self._rows: dict[str, PartitionEntry] = {}

    def ensure(self) -> None:
        return None

    def upsert_pending(self, partition_key: str, source_path: str) -> None:
        if partition_key in self._rows:
            return
        self._rows[partition_key] = PartitionEntry(
            partition_key=partition_key,
            source_path=source_path,
            state=PENDING,
        )

    def get(self, partition_key: str) -> PartitionEntry | None:
        return self._rows.get(partition_key)

    def transition(
        self,
        partition_key: str,
        dst: str,
        *,
        expected_src: str | None = None,
        file_count: int | None = None,
        byte_count: int | None = None,
        error_message: str | None = None,
    ) -> None:
        entry = self._rows.get(partition_key)
        if entry is None:
            raise KeyError(partition_key)
        if expected_src is not None and entry.state != expected_src:
            raise ValueError(
                f"expected state {expected_src} for {partition_key}, "
                f"found {entry.state}"
            )
        assert_transition(entry.state, dst)
        self._rows[partition_key] = PartitionEntry(
            partition_key=entry.partition_key,
            source_path=entry.source_path,
            state=dst,
            file_count=file_count if file_count is not None else entry.file_count,
            byte_count=byte_count if byte_count is not None else entry.byte_count,
            error_message=error_message
            if error_message is not None
            else (None if dst != FAILED else entry.error_message),
        )

    def pending_or_failed(self) -> list[PartitionEntry]:
        return [e for e in self._rows.values() if e.state in (PENDING, FAILED)]

    def in_state(self, state: str) -> list[PartitionEntry]:
        return [e for e in self._rows.values() if e.state == state]


class DeltaControlTable:
    """Spark-backed control table; used in jobs."""

    def __init__(self, spark, table_fqn: str) -> None:
        self._spark = spark
        self._fqn = table_fqn

    def ensure(self) -> None:
        self._spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {self._fqn} (
              partition_key   STRING NOT NULL,
              source_path     STRING NOT NULL,
              state           STRING NOT NULL,
              file_count      BIGINT,
              byte_count      BIGINT,
              error_message   STRING,
              updated_at      TIMESTAMP
            ) USING DELTA
            TBLPROPERTIES (delta.enableChangeDataFeed = false)
            """
        )

    def upsert_pending(self, partition_key: str, source_path: str) -> None:
        self._spark.sql(
            f"""
            MERGE INTO {self._fqn} t
            USING (SELECT '{_esc(partition_key)}' AS partition_key,
                          '{_esc(source_path)}'  AS source_path) s
            ON t.partition_key = s.partition_key
            WHEN NOT MATCHED THEN INSERT
              (partition_key, source_path, state, updated_at)
              VALUES (s.partition_key, s.source_path, '{PENDING}',
                      current_timestamp())
            """
        )

    def get(self, partition_key: str) -> PartitionEntry | None:
        rows = self._spark.sql(
            f"""
            SELECT partition_key, source_path, state, file_count,
                   byte_count, error_message
              FROM {self._fqn}
             WHERE partition_key = '{_esc(partition_key)}'
            """
        ).collect()
        if not rows:
            return None
        r = rows[0]
        return PartitionEntry(
            partition_key=r["partition_key"],
            source_path=r["source_path"],
            state=r["state"],
            file_count=r["file_count"],
            byte_count=r["byte_count"],
            error_message=r["error_message"],
        )

    def transition(
        self,
        partition_key: str,
        dst: str,
        *,
        expected_src: str | None = None,
        file_count: int | None = None,
        byte_count: int | None = None,
        error_message: str | None = None,
    ) -> None:
        entry = self.get(partition_key)
        if entry is None:
            raise KeyError(partition_key)
        if expected_src is not None and entry.state != expected_src:
            raise ValueError(
                f"expected state {expected_src} for {partition_key}, "
                f"found {entry.state}"
            )
        assert_transition(entry.state, dst)
        sets = [
            f"state = '{dst}'",
            "updated_at = current_timestamp()",
        ]
        if file_count is not None:
            sets.append(f"file_count = {int(file_count)}")
        if byte_count is not None:
            sets.append(f"byte_count = {int(byte_count)}")
        if error_message is not None:
            sets.append(f"error_message = '{_esc(error_message)}'")
        elif dst != FAILED:
            sets.append("error_message = NULL")
        set_clause = ", ".join(sets)
        self._spark.sql(
            f"""
            UPDATE {self._fqn}
               SET {set_clause}
             WHERE partition_key = '{_esc(partition_key)}'
               AND state = '{entry.state}'
            """
        )

    def pending_or_failed(self) -> list[PartitionEntry]:
        return self._select_where(f"state IN ('{PENDING}', '{FAILED}')")

    def in_state(self, state: str) -> list[PartitionEntry]:
        return self._select_where(f"state = '{state}'")

    def _select_where(self, where: str) -> list[PartitionEntry]:
        rows = self._spark.sql(
            f"""
            SELECT partition_key, source_path, state, file_count,
                   byte_count, error_message
              FROM {self._fqn}
             WHERE {where}
             ORDER BY partition_key
            """
        ).collect()
        return [
            PartitionEntry(
                partition_key=r["partition_key"],
                source_path=r["source_path"],
                state=r["state"],
                file_count=r["file_count"],
                byte_count=r["byte_count"],
                error_message=r["error_message"],
            )
            for r in rows
        ]


def _esc(s: str) -> str:
    return s.replace("'", "''")
