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
    dataset_name: str
    partition_key: str
    source_path: str
    state: str
    file_count: int | None = None
    byte_count: int | None = None
    error_message: str | None = None


class ControlTable(Protocol):
    def ensure(self) -> None: ...

    def upsert_pending(
        self, dataset_name: str, partition_key: str, source_path: str
    ) -> None: ...

    def get(self, dataset_name: str, partition_key: str) -> PartitionEntry | None: ...

    def transition(
        self,
        dataset_name: str,
        partition_key: str,
        dst: str,
        *,
        expected_src: str | None = None,
        file_count: int | None = None,
        byte_count: int | None = None,
        error_message: str | None = None,
    ) -> None: ...

    def pending_or_failed(
        self, dataset_name: str | None = None
    ) -> list[PartitionEntry]: ...

    def in_state(
        self, state: str, dataset_name: str | None = None
    ) -> list[PartitionEntry]: ...


class InMemoryControlTable:
    """Reference implementation backing on a dict; used by tests."""

    def __init__(self) -> None:
        self._rows: dict[tuple[str, str], PartitionEntry] = {}

    def ensure(self) -> None:
        return None

    def upsert_pending(
        self, dataset_name: str, partition_key: str, source_path: str
    ) -> None:
        key = (dataset_name, partition_key)
        if key in self._rows:
            return
        self._rows[key] = PartitionEntry(
            dataset_name=dataset_name,
            partition_key=partition_key,
            source_path=source_path,
            state=PENDING,
        )

    def get(self, dataset_name: str, partition_key: str) -> PartitionEntry | None:
        return self._rows.get((dataset_name, partition_key))

    def transition(
        self,
        dataset_name: str,
        partition_key: str,
        dst: str,
        *,
        expected_src: str | None = None,
        file_count: int | None = None,
        byte_count: int | None = None,
        error_message: str | None = None,
    ) -> None:
        key = (dataset_name, partition_key)
        entry = self._rows.get(key)
        if entry is None:
            raise KeyError(key)
        if expected_src is not None and entry.state != expected_src:
            raise ValueError(
                f"expected state {expected_src} for {key}, found {entry.state}"
            )
        assert_transition(entry.state, dst)
        self._rows[key] = PartitionEntry(
            dataset_name=entry.dataset_name,
            partition_key=entry.partition_key,
            source_path=entry.source_path,
            state=dst,
            file_count=file_count if file_count is not None else entry.file_count,
            byte_count=byte_count if byte_count is not None else entry.byte_count,
            error_message=error_message
            if error_message is not None
            else (None if dst != FAILED else entry.error_message),
        )

    def pending_or_failed(
        self, dataset_name: str | None = None
    ) -> list[PartitionEntry]:
        return [
            e
            for e in self._rows.values()
            if e.state in (PENDING, FAILED)
            and (dataset_name is None or e.dataset_name == dataset_name)
        ]

    def in_state(
        self, state: str, dataset_name: str | None = None
    ) -> list[PartitionEntry]:
        return [
            e
            for e in self._rows.values()
            if e.state == state
            and (dataset_name is None or e.dataset_name == dataset_name)
        ]


class DeltaControlTable:
    def __init__(self, spark, table_fqn: str) -> None:
        self._spark = spark
        self._fqn = table_fqn

    def ensure(self) -> None:
        self._spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {self._fqn} (
              dataset_name    STRING NOT NULL,
              partition_key   STRING NOT NULL,
              source_path     STRING NOT NULL,
              state           STRING NOT NULL,
              file_count      BIGINT,
              byte_count      BIGINT,
              error_message   STRING,
              updated_at      TIMESTAMP
            ) USING DELTA
            """
        )

    def upsert_pending(
        self, dataset_name: str, partition_key: str, source_path: str
    ) -> None:
        self._spark.sql(
            f"""
            MERGE INTO {self._fqn} t
            USING (SELECT
                     '{_esc(dataset_name)}'  AS dataset_name,
                     '{_esc(partition_key)}' AS partition_key,
                     '{_esc(source_path)}'   AS source_path) s
            ON t.dataset_name = s.dataset_name
               AND t.partition_key = s.partition_key
            WHEN NOT MATCHED THEN INSERT
              (dataset_name, partition_key, source_path, state, updated_at)
              VALUES (s.dataset_name, s.partition_key, s.source_path,
                      '{PENDING}', current_timestamp())
            """
        )

    def get(self, dataset_name: str, partition_key: str) -> PartitionEntry | None:
        rows = self._spark.sql(
            f"""
            SELECT dataset_name, partition_key, source_path, state,
                   file_count, byte_count, error_message
              FROM {self._fqn}
             WHERE dataset_name = '{_esc(dataset_name)}'
               AND partition_key = '{_esc(partition_key)}'
            """
        ).collect()
        if not rows:
            return None
        return _row_to_entry(rows[0])

    def transition(
        self,
        dataset_name: str,
        partition_key: str,
        dst: str,
        *,
        expected_src: str | None = None,
        file_count: int | None = None,
        byte_count: int | None = None,
        error_message: str | None = None,
    ) -> None:
        entry = self.get(dataset_name, partition_key)
        if entry is None:
            raise KeyError((dataset_name, partition_key))
        if expected_src is not None and entry.state != expected_src:
            raise ValueError(
                f"expected state {expected_src} for "
                f"({dataset_name}, {partition_key}), found {entry.state}"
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
             WHERE dataset_name = '{_esc(dataset_name)}'
               AND partition_key = '{_esc(partition_key)}'
               AND state = '{entry.state}'
            """
        )

    def pending_or_failed(
        self, dataset_name: str | None = None
    ) -> list[PartitionEntry]:
        where = f"state IN ('{PENDING}', '{FAILED}')"
        if dataset_name is not None:
            where += f" AND dataset_name = '{_esc(dataset_name)}'"
        return self._select_where(where)

    def in_state(
        self, state: str, dataset_name: str | None = None
    ) -> list[PartitionEntry]:
        where = f"state = '{state}'"
        if dataset_name is not None:
            where += f" AND dataset_name = '{_esc(dataset_name)}'"
        return self._select_where(where)

    def _select_where(self, where: str) -> list[PartitionEntry]:
        rows = self._spark.sql(
            f"""
            SELECT dataset_name, partition_key, source_path, state,
                   file_count, byte_count, error_message
              FROM {self._fqn}
             WHERE {where}
             ORDER BY dataset_name, partition_key
            """
        ).collect()
        return [_row_to_entry(r) for r in rows]


def _row_to_entry(r) -> PartitionEntry:
    return PartitionEntry(
        dataset_name=r["dataset_name"],
        partition_key=r["partition_key"],
        source_path=r["source_path"],
        state=r["state"],
        file_count=r["file_count"],
        byte_count=r["byte_count"],
        error_message=r["error_message"],
    )


def _esc(s: str) -> str:
    return s.replace("'", "''")
