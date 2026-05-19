import pytest

from avro_ingestion.control_table import (
    ARCHIVED,
    DONE,
    FAILED,
    PENDING,
    RUNNING,
    InMemoryControlTable,
    assert_transition,
    is_valid_transition,
)


def test_valid_transitions_table():
    assert is_valid_transition(PENDING, RUNNING)
    assert is_valid_transition(RUNNING, DONE)
    assert is_valid_transition(RUNNING, FAILED)
    assert is_valid_transition(FAILED, RUNNING)
    assert is_valid_transition(DONE, ARCHIVED)
    assert is_valid_transition(DONE, RUNNING)


def test_invalid_transitions():
    assert not is_valid_transition(PENDING, DONE)
    assert not is_valid_transition(PENDING, ARCHIVED)
    assert not is_valid_transition(ARCHIVED, RUNNING)
    assert not is_valid_transition(ARCHIVED, DONE)
    assert not is_valid_transition(DONE, FAILED)
    assert not is_valid_transition("BOGUS", DONE)


def test_assert_transition_raises():
    with pytest.raises(ValueError):
        assert_transition(PENDING, ARCHIVED)


def test_upsert_pending_is_idempotent():
    ct = InMemoryControlTable()
    ct.upsert_pending("events", "2023-01", "/Volumes/x/events/year=2023/month=01")
    ct.upsert_pending("events", "2023-01", "/Volumes/x/events/year=2023/month=01")
    pending = ct.in_state(PENDING)
    assert len(pending) == 1
    assert pending[0].partition_key == "2023-01"
    assert pending[0].dataset_name == "events"


def test_keyed_by_dataset_and_partition():
    ct = InMemoryControlTable()
    ct.upsert_pending("events", "2023-01", "/src/events/year=2023/month=01")
    ct.upsert_pending("logs", "2023-01", "/src/logs/year=2023/month=01")
    assert ct.get("events", "2023-01").source_path.endswith("events/year=2023/month=01")
    assert ct.get("logs", "2023-01").source_path.endswith("logs/year=2023/month=01")
    # Distinct rows even when partition_key collides across datasets.
    assert len(ct.in_state(PENDING)) == 2


def test_happy_path_pending_running_done_archived():
    ct = InMemoryControlTable()
    ct.upsert_pending("events", "2023-01", "/src/events/year=2023/month=01")
    ct.transition("events", "2023-01", RUNNING, expected_src=PENDING)
    assert ct.get("events", "2023-01").state == RUNNING

    ct.transition(
        "events", "2023-01", DONE, expected_src=RUNNING, file_count=42, byte_count=4096
    )
    entry = ct.get("events", "2023-01")
    assert entry.state == DONE
    assert entry.file_count == 42
    assert entry.byte_count == 4096

    ct.transition("events", "2023-01", ARCHIVED, expected_src=DONE)
    assert ct.get("events", "2023-01").state == ARCHIVED


def test_failed_path_then_resume():
    ct = InMemoryControlTable()
    ct.upsert_pending("events", "2023-02", "/src/events/year=2023/month=02")
    ct.transition("events", "2023-02", RUNNING, expected_src=PENDING)
    ct.transition(
        "events", "2023-02", FAILED, expected_src=RUNNING, error_message="boom"
    )
    assert ct.get("events", "2023-02").error_message == "boom"

    ct.transition("events", "2023-02", RUNNING, expected_src=FAILED)
    ct.transition(
        "events", "2023-02", DONE, expected_src=RUNNING, file_count=10, byte_count=1024
    )
    entry = ct.get("events", "2023-02")
    assert entry.state == DONE
    assert entry.error_message is None


def test_expected_src_mismatch_raises():
    ct = InMemoryControlTable()
    ct.upsert_pending("events", "2023-03", "/src/events/year=2023/month=03")
    ct.transition("events", "2023-03", RUNNING, expected_src=PENDING)
    with pytest.raises(ValueError):
        ct.transition("events", "2023-03", DONE, expected_src=PENDING)


def test_pending_or_failed_filters_correctly():
    ct = InMemoryControlTable()
    for k in ("2023-01", "2023-02", "2023-03"):
        ct.upsert_pending("events", k, f"/src/events/year=2023/month={k[-2:]}")
    ct.upsert_pending("logs", "2023-01", "/src/logs/year=2023/month=01")

    ct.transition("events", "2023-02", RUNNING, expected_src=PENDING)
    ct.transition("events", "2023-02", DONE, expected_src=RUNNING)
    ct.transition("events", "2023-03", RUNNING, expected_src=PENDING)
    ct.transition("events", "2023-03", FAILED, expected_src=RUNNING)

    all_keys = sorted((e.dataset_name, e.partition_key) for e in ct.pending_or_failed())
    assert all_keys == [
        ("events", "2023-01"),
        ("events", "2023-03"),
        ("logs", "2023-01"),
    ]

    # dataset_name filter narrows results.
    only_events = sorted(
        e.partition_key for e in ct.pending_or_failed(dataset_name="events")
    )
    assert only_events == ["2023-01", "2023-03"]
