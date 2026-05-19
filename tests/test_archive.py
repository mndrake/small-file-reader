import pytest

from avro_ingestion.archive import (
    DbutilsFileMover,  # noqa: F401 - imported to ensure module loads
    MovePlan,
    _ensure_same_container,
    archive_partition,
    plan_moves,
)


class FakeMover:
    def __init__(self, files):
        self._files = list(files)
        self.moved: list[tuple[str, str]] = []
        self.created_dirs: list[str] = []

    def list_files(self, path):
        return [f for f in self._files if f.startswith(path)]

    def mkdirs(self, path):
        self.created_dirs.append(path)

    def move(self, src, dst):
        self.moved.append((src, dst))

    def exists(self, path):
        return True


def test_plan_moves_preserves_relative_subpath():
    src_root = "/Volumes/main/raw/landing"
    arc_root = "/Volumes/main/raw/landing/_archive"
    files = [
        "/Volumes/main/raw/landing/year=2023/month=01/day=05/hour=10/a.avro",
        "/Volumes/main/raw/landing/year=2023/month=01/day=05/hour=11/b.avro",
    ]
    plans = plan_moves(files, src_root, arc_root)
    assert plans == [
        MovePlan(
            files[0],
            "/Volumes/main/raw/landing/_archive/year=2023/month=01/day=05/hour=10/a.avro",
        ),
        MovePlan(
            files[1],
            "/Volumes/main/raw/landing/_archive/year=2023/month=01/day=05/hour=11/b.avro",
        ),
    ]


def test_plan_moves_rejects_outside_root():
    with pytest.raises(ValueError):
        plan_moves(
            ["/Volumes/other/raw/landing/year=2023/month=01/a.avro"],
            "/Volumes/main/raw/landing",
            "/Volumes/main/raw/landing/_archive",
        )


def test_plan_moves_handles_trailing_slashes():
    plans = plan_moves(
        ["/src/year=2023/month=01/a.avro"],
        "/src/",
        "/src/_archive/",
    )
    assert plans[0].destination == "/src/_archive/year=2023/month=01/a.avro"


def test_ensure_same_container_volume():
    _ensure_same_container(
        "/Volumes/main/raw/landing",
        "/Volumes/main/raw/landing/_archive",
    )


def test_ensure_same_container_volume_mismatch():
    with pytest.raises(ValueError):
        _ensure_same_container(
            "/Volumes/main/raw/landing",
            "/Volumes/main/cold/landing/_archive",
        )


def test_ensure_same_container_abfss_match():
    _ensure_same_container(
        "abfss://landing@acct.dfs.core.windows.net/raw",
        "abfss://landing@acct.dfs.core.windows.net/raw/_archive",
    )


def test_ensure_same_container_abfss_cross_container():
    with pytest.raises(ValueError):
        _ensure_same_container(
            "abfss://landing@acct.dfs.core.windows.net/raw",
            "abfss://archive@acct.dfs.core.windows.net/raw",
        )


def test_archive_partition_dry_run_no_side_effects():
    files = [
        "/src/year=2023/month=01/a.avro",
        "/src/year=2023/month=01/b.avro",
    ]
    mover = FakeMover(files)
    plans, moved = archive_partition(
        mover,
        "/src/year=2023/month=01",
        "/src",
        "/src/_archive",
        dry_run=True,
    )
    assert len(plans) == 2
    assert moved == 0
    assert mover.moved == []
    assert mover.created_dirs == []


def test_archive_partition_executes_moves():
    files = [
        "/src/year=2023/month=01/day=01/a.avro",
        "/src/year=2023/month=01/day=02/b.avro",
    ]
    mover = FakeMover(files)
    plans, moved = archive_partition(
        mover,
        "/src/year=2023/month=01",
        "/src",
        "/src/_archive",
        dry_run=False,
    )
    assert moved == 2
    assert len(mover.moved) == 2
    assert mover.moved[0] == (
        "/src/year=2023/month=01/day=01/a.avro",
        "/src/_archive/year=2023/month=01/day=01/a.avro",
    )
    # mkdirs is called once per unique destination directory.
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
        dry_run=False,
    )
    assert plans == []
    assert moved == 0
