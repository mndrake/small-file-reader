from avro_ingestion.backfill import FileInfo, filter_files_for_backfill


def _f(path, mod=0, size=100):
    return FileInfo(path=path, size_bytes=size, mod_time_ms=mod)


def test_filter_files_for_backfill_inclusive_of_cutover():
    files = [
        _f("/a.avro", mod=50),
        _f("/b.avro", mod=100),  # boundary belongs to backfill
        _f("/c.avro", mod=101),  # post-cutover, owned by incremental
    ]
    eligible = filter_files_for_backfill(files, cutover_epoch_ms=100)
    assert [f.path for f in eligible] == ["/a.avro", "/b.avro"]


def test_filter_files_for_backfill_drops_everything_when_cutover_is_zero():
    files = [_f("/a.avro", mod=1), _f("/b.avro", mod=2)]
    # mod_time <= 0 means "older than the unix epoch" — none qualify.
    assert filter_files_for_backfill(files, cutover_epoch_ms=0) == []


def test_filter_files_for_backfill_handles_empty():
    assert filter_files_for_backfill([], 100) == []


def test_filter_files_for_backfill_keeps_all_when_cutover_is_in_future():
    files = [_f("/a.avro", mod=50), _f("/b.avro", mod=100)]
    eligible = filter_files_for_backfill(files, cutover_epoch_ms=10**13)
    assert eligible == files
