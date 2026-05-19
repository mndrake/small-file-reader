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
    ct.upsert_pending("2023-01", "/Volumes/x/year=2023/month=01")
    ct.upsert_pending("2023-01", "/Volumes/x/year=2023/month=01")
    pending = ct.in_state(PENDING)
    assert len(pending) == 1
    assert pending[0].partition_key == "2023-01"


def test_happy_path_pending_running_done_archived():
    ct = InMemoryControlTable()
    ct.upsert_pending("2023-01", "/src/year=2023/month=01")

    ct.transition("2023-01", RUNNING, expected_src=PENDING)
    assert ct.get("2023-01").state == RUNNING

    ct.transition("2023-01", DONE, expected_src=RUNNING, file_count=42, byte_count=4096)
    entry = ct.get("2023-01")
    assert entry.state == DONE
    assert entry.file_count == 42
    assert entry.byte_count == 4096

    ct.transition("2023-01", ARCHIVED, expected_src=DONE)
    assert ct.get("2023-01").state == ARCHIVED


def test_failed_path_then_resume():
    ct = InMemoryControlTable()
    ct.upsert_pending("2023-02", "/src/year=2023/month=02")
    ct.transition("2023-02", RUNNING, expected_src=PENDING)
    ct.transition("2023-02", FAILED, expected_src=RUNNING, error_message="boom")
    entry = ct.get("2023-02")
    assert entry.state == FAILED
    assert entry.error_message == "boom"

    # Resume: FAILED -> RUNNING -> DONE; error_message should clear on success.
    ct.transition("2023-02", RUNNING, expected_src=FAILED)
    ct.transition("2023-02", DONE, expected_src=RUNNING, file_count=10, byte_count=1024)
    entry = ct.get("2023-02")
    assert entry.state == DONE
    assert entry.error_message is None


def test_expected_src_mismatch_raises():
    ct = InMemoryControlTable()
    ct.upsert_pending("2023-03", "/src/year=2023/month=03")
    ct.transition("2023-03", RUNNING, expected_src=PENDING)
    with pytest.raises(ValueError):
        ct.transition("2023-03", DONE, expected_src=PENDING)


def test_pending_or_failed_filters_correctly():
    ct = InMemoryControlTable()
    ct.upsert_pending("2023-01", "/src/year=2023/month=01")
    ct.upsert_pending("2023-02", "/src/year=2023/month=02")
    ct.upsert_pending("2023-03", "/src/year=2023/month=03")
    ct.transition("2023-02", RUNNING, expected_src=PENDING)
    ct.transition("2023-02", DONE, expected_src=RUNNING)
    ct.transition("2023-03", RUNNING, expected_src=PENDING)
    ct.transition("2023-03", FAILED, expected_src=RUNNING)

    keys = sorted(e.partition_key for e in ct.pending_or_failed())
    assert keys == ["2023-01", "2023-03"]
