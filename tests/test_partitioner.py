import pytest

from avro_ingestion.partitioner import (
    YearMonth,
    parse_year_month,
    year_month_range,
)


def test_year_month_validates_month():
    with pytest.raises(ValueError):
        YearMonth(2024, 13)
    with pytest.raises(ValueError):
        YearMonth(2024, 0)


def test_key_format():
    assert YearMonth(2023, 4).key == "2023-04"
    assert YearMonth(2023, 12).key == "2023-12"


def test_next_rolls_year():
    assert YearMonth(2023, 12).next() == YearMonth(2024, 1)
    assert YearMonth(2023, 6).next() == YearMonth(2023, 7)


def test_parse_year_month_accepts_bare_year():
    assert parse_year_month("2024") == YearMonth(2024, 1)
    assert parse_year_month("2024-07") == YearMonth(2024, 7)


def test_parse_year_month_rejects_garbage():
    with pytest.raises(ValueError):
        parse_year_month("2024-07-15")


def test_range_inclusive_year():
    months = year_month_range("2023", "2023")
    assert len(months) == 12
    assert months[0] == YearMonth(2023, 1)
    assert months[-1] == YearMonth(2023, 12)


def test_range_cross_year():
    months = year_month_range("2022-11", "2023-02")
    assert [m.key for m in months] == ["2022-11", "2022-12", "2023-01", "2023-02"]


def test_range_single_month():
    months = year_month_range("2023-05", "2023-05")
    assert months == [YearMonth(2023, 5)]


def test_range_rejects_reversed():
    with pytest.raises(ValueError):
        year_month_range("2023-06", "2023-05")


def test_source_subpath_strips_trailing_slash():
    ym = YearMonth(2024, 3)
    assert (
        ym.source_subpath("/Volumes/main/raw/landing/")
        == "/Volumes/main/raw/landing/year=2024/month=03"
    )
    assert (
        ym.source_subpath("abfss://landing@acct.dfs.core.windows.net")
        == "abfss://landing@acct.dfs.core.windows.net/year=2024/month=03"
    )
