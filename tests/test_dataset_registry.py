from datetime import datetime, timedelta, timezone

import pytest

from avro_ingestion.dataset_registry import (
    DatasetEntry,
    InMemoryDatasetRegistry,
    cutover_now,
)


def _entry(name="events", **overrides):
    defaults = dict(
        name=name,
        source_subpath=name,
        target_table=f"main.bronze.{name}",
        cutover_ts=datetime(2024, 5, 19, 12, 34, 56, tzinfo=timezone.utc),
        enabled=True,
    )
    defaults.update(overrides)
    return DatasetEntry(**defaults)


def test_entry_validates_name():
    with pytest.raises(ValueError):
        _entry(name="")
    with pytest.raises(ValueError):
        _entry(name="bad/name")


def test_entry_validates_target_table():
    with pytest.raises(ValueError):
        _entry(target_table="missing_dots")


def test_cutover_epoch_ms_is_utc():
    e = _entry()
    # 2024-05-19T12:34:56 UTC == 1716122096 epoch seconds == 1716122096000 ms.
    assert e.cutover_epoch_ms() == 1716122096000


def test_cutover_naive_ts_treated_as_utc():
    e = _entry(cutover_ts=datetime(2024, 5, 19, 12, 34, 56))
    assert e.cutover_epoch_ms() == 1716122096000


def test_modified_after_iso_format_is_second_precision():
    e = _entry()
    assert e.modified_after_iso() == "2024-05-19T12:34:56"


def test_source_path_joins_root_and_subpath():
    e = _entry(source_subpath="events")
    assert e.source_path("/Volumes/main/raw/landing") == "/Volumes/main/raw/landing/events"
    assert (
        e.source_path("/Volumes/main/raw/landing/")
        == "/Volumes/main/raw/landing/events"
    )


def test_archive_path_mirrors_layout():
    e = _entry(source_subpath="events")
    assert (
        e.archive_path("/Volumes/main/raw/landing/_archive")
        == "/Volumes/main/raw/landing/_archive/events"
    )


def test_state_path_groups_by_dataset_and_kind():
    e = _entry(source_subpath="events")
    assert (
        e.state_path("/Volumes/main/raw/_state", "schema")
        == "/Volumes/main/raw/_state/events/schema"
    )
    assert (
        e.state_path("/Volumes/main/raw/_state", "checkpoint")
        == "/Volumes/main/raw/_state/events/checkpoint"
    )


def test_in_memory_registry_filters_disabled():
    reg = InMemoryDatasetRegistry()
    reg.upsert(_entry(name="events"))
    reg.upsert(_entry(name="logs", enabled=False))
    enabled = reg.list_enabled()
    assert [e.name for e in enabled] == ["events"]


def test_in_memory_registry_upsert_is_replacing():
    reg = InMemoryDatasetRegistry()
    reg.upsert(_entry(name="events", target_table="main.bronze.events_v1"))
    reg.upsert(_entry(name="events", target_table="main.bronze.events_v2"))
    assert reg.get("events").target_table == "main.bronze.events_v2"


def test_cutover_now_strips_microseconds_and_applies_lag():
    before = datetime.now(tz=timezone.utc)
    cutover = cutover_now(lag=timedelta(seconds=60))
    assert cutover.microsecond == 0
    # Lag pushed it >= 59s before the call started.
    assert (before - cutover).total_seconds() >= 59
