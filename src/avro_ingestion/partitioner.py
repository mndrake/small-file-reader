from __future__ import annotations

from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True, order=True)
class YearMonth:
    year: int
    month: int

    def __post_init__(self) -> None:
        if not 1 <= self.month <= 12:
            raise ValueError(f"month out of range: {self.month}")
        if self.year < 1900 or self.year > 9999:
            raise ValueError(f"year out of range: {self.year}")

    @property
    def key(self) -> str:
        return f"{self.year:04d}-{self.month:02d}"

    def source_subpath(self, source_root: str) -> str:
        root = source_root.rstrip("/")
        return f"{root}/year={self.year:04d}/month={self.month:02d}"

    def archive_subpath(self, archive_root: str) -> str:
        root = archive_root.rstrip("/")
        return f"{root}/year={self.year:04d}/month={self.month:02d}"

    def next(self) -> "YearMonth":
        if self.month == 12:
            return YearMonth(self.year + 1, 1)
        return YearMonth(self.year, self.month + 1)


def parse_year_month(s: str) -> YearMonth:
    parts = s.split("-")
    if len(parts) == 1:
        return YearMonth(int(parts[0]), 1)
    if len(parts) == 2:
        return YearMonth(int(parts[0]), int(parts[1]))
    raise ValueError(f"expected YYYY or YYYY-MM, got: {s!r}")


def year_month_range(start: str, end: str) -> list[YearMonth]:
    """Inclusive [start, end] range, expanding bare years to Jan..Dec.

    `start="2023"` -> 2023-01; `end="2023"` -> 2023-12.
    `end` must not precede `start`.
    """
    start_ym = parse_year_month(start)
    end_ym = (
        YearMonth(int(end), 12) if "-" not in end else parse_year_month(end)
    )
    if end_ym < start_ym:
        raise ValueError(f"end {end_ym.key} precedes start {start_ym.key}")
    out: list[YearMonth] = []
    cur = start_ym
    while cur <= end_ym:
        out.append(cur)
        cur = cur.next()
    return out


def partition_for_date(d: date) -> YearMonth:
    return YearMonth(d.year, d.month)
