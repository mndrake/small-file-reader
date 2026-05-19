import pytest

from avro_ingestion.archive import (
    DbutilsFileMover,  # noqa: F401 - exercise the import
    FileToArchive,
    MovePlan,
    _ensure_same_container,
    archive_partition,
    filter_files_for_archive,
    plan_moves,
)


class FakeMover:
    def __init__(self, files):
        # files: list[FileToArchive]
        self._files = list(files)
        self.moved: list[tuple[str, str]] = []
        self.created_dirs: list[str] = []

    def list_files(self, path):
        return [f for f in self._files if f.path.startswith(path)]

    def mkdirs(self, path):
        self.created_dirs.append(path)

    def move(self, src, dst):
        self.moved.append((src, dst))

    def exists(self, path):
        return True


def _f(path, mod=0):
    return FileToArchive(path=path, mod_time_ms=mod)


def test_filter_files_for_archive_inclusive_of_cutover():
    files = [
        _f("/a.avro", mod=99),
        _f("/b.avro", mod=100),  # boundary: backfill-era
        _f("/c.avro", mod=101),  # incremental-era
    ]
    eligible = filter_files_for_archive(files, cutover_epoch_ms=100)
    assert [f.path for f in eligible] == ["/a.avro", "/b.avro"]


def test_filter_files_for_archive_empty_list():
    assert filter_files_for_archive([], 100) == []


def test_plan_moves_preserves_relative_subpath():
    src_root = "/Volumes/main/raw/landing/events"
    arc_root = "/Volumes/main/raw/landing/_archive/events"
    files = [
        _f("/Volumes/main/raw/landing/events/year=2023/month=01/day=05/hour=10/a.avro"),
        _f("/Volumes/main/raw/landing/events/year=2023/month=01/day=05/hour=11/b.avro"),
    ]
    plans = plan_moves(files, src_root, arc_root)
    assert plans == [
        MovePlan(
            files[0].path,
            "/Volumes/main/raw/landing/_archive/events/year=2023/month=01/day=05/hour=10/a.avro",
        ),
        MovePlan(
            files[1].path,
            "/Volumes/main/raw/landing/_archive/events/year=2023/month=01/day=05/hour=11/b.avro",
        ),
    ]


def test_plan_moves_accepts_bare_strings():
    plans = plan_moves(
        ["/src/year=2023/month=01/a.avro"],
        "/src",
        "/src/_archive",
    )
    assert plans[0].destination == "/src/_archive/year=2023/month=01/a.avro"


def test_plan_moves_rejects_outside_root():
    with pytest.raises(ValueError):
        plan_moves(
            [_f("/Volumes/other/raw/landing/year=2023/month=01/a.avro")],
            "/Volumes/main/raw/landing",
            "/Volumes/main/raw/landing/_archive",
        )


def test_ensure_same_container_volume():
    _ensure_same_container(
        "/Volumes/main/raw/landing/events",
        "/Volumes/main/raw/landing/_archive/events",
    )


def test_ensure_same_container_volume_mismatch():
    with pytest.raises(ValueError):
        _ensure_same_container(
            "/Volumes/main/raw/landing/events",
            "/Volumes/main/cold/landing/_archive/events",
        )


def test_ensure_same_container_abfss_match():
    _ensure_same_container(
        "abfss://landing@acct.dfs.core.windows.net/raw/events",
        "abfss://landing@acct.dfs.core.windows.net/raw/_archive/events",
    )


def test_ensure_same_container_abfss_cross_container():
    with pytest.raises(ValueError):
        _ensure_same_container(
            "abfss://landing@acct.dfs.core.windows.net/raw",
            "abfss://archive@acct.dfs.core.windows.net/raw",
        )


def test_archive_partition_filters_post_cutover_files():
    files = [
        _f("/src/year=2023/month=01/a.avro", mod=50),   # backfill-era
        _f("/src/year=2023/month=01/b.avro", mod=100),  # at cutover -> included
        _f("/src/year=2023/month=01/c.avro", mod=150),  # post-cutover -> skipped
    ]
    mover = FakeMover(files)
    plans, moved = archive_partition(
        mover,
        "/src/year=2023/month=01",
        "/src",
        "/src/_archive",
        cutover_epoch_ms=100,
        dry_run=False,
    )
    assert moved == 2
    assert [p.source for p in plans] == [files[0].path, files[1].path]
    assert mover.moved == [
        (files[0].path, "/src/_archive/year=2023/month=01/a.avro"),
        (files[1].path, "/src/_archive/year=2023/month=01/b.avro"),
    ]


def test_archive_partition_dry_run_no_side_effects():
    files = [
        _f("/src/year=2023/month=01/a.avro", mod=10),
        _f("/src/year=2023/month=01/b.avro", mod=20),
    ]
    mover = FakeMover(files)
    plans, moved = archive_partition(
        mover,
        "/src/year=2023/month=01",
        "/src",
        "/src/_archive",
        cutover_epoch_ms=1_000_000_000_000,
        dry_run=True,
    )
    assert len(plans) == 2
    assert moved == 0
    assert mover.moved == []
    assert mover.created_dirs == []


def test_archive_partition_executes_moves_and_creates_unique_dest_dirs():
    files = [
        _f("/src/year=2023/month=01/day=01/a.avro", mod=10),
        _f("/src/year=2023/month=01/day=02/b.avro", mod=20),
    ]
    mover = FakeMover(files)
    plans, moved = archive_partition(
        mover,
        "/src/year=2023/month=01",
        "/src",
        "/src/_archive",
        cutover_epoch_ms=1_000_000_000_000,
        dry_run=False,
    )
    assert moved == 2
    assert len(mover.moved) == 2
    assert sorted(mover.created_dirs) == [
        "/src/_archive/year=2023/month=01/day=01",
        "/src/_archive/year=2023/month=01/day=02",
    ]


def test_archive_partition_empty_source():
    mover = FakeMover([])
    plans, moved = archive_partition(
        mover,
        "/src/year=2023/month=09",
        "/src",
        "/src/_archive",
        cutover_epoch_ms=1_000_000_000_000,
        dry_run=False,
    )
    assert plans == []
    assert moved == 0


def test_archive_partition_skips_all_when_all_post_cutover():
    files = [
        _f("/src/year=2024/month=06/a.avro", mod=200),
        _f("/src/year=2024/month=06/b.avro", mod=300),
    ]
    mover = FakeMover(files)
    plans, moved = archive_partition(
        mover,
        "/src/year=2024/month=06",
        "/src",
        "/src/_archive",
        cutover_epoch_ms=100,
        dry_run=False,
    )
    assert plans == []
    assert moved == 0
    assert mover.moved == []
