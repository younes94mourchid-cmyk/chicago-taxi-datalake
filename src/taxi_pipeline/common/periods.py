"""Helpers around the ``YYYY-MM`` month strings used to partition the lake."""
from __future__ import annotations

import re
from datetime import date

_MONTH_RE = re.compile(r"^(\d{4})-(0[1-9]|1[0-2])$")


def parse_month(value: str) -> date:
    match = _MONTH_RE.match(value.strip())
    if not match:
        raise ValueError(f"Invalid month {value!r}, expected YYYY-MM")
    return date(int(match.group(1)), int(match.group(2)), 1)


def next_month(d: date) -> date:
    return date(d.year + (d.month // 12), d.month % 12 + 1, 1)


def month_range(start_month: str, end_month: str) -> list[str]:
    """Inclusive list of months between ``start_month`` and ``end_month``."""
    start, end = parse_month(start_month), parse_month(end_month)
    if start > end:
        raise ValueError(f"start_month {start_month} is after end_month {end_month}")
    months, current = [], start
    while current <= end:
        months.append(current.strftime("%Y-%m"))
        current = next_month(current)
    return months


def month_bounds(month: str) -> tuple[str, str]:
    """Half-open ``[start, end)`` ISO timestamps for a month (SoQL floating timestamps)."""
    start = parse_month(month)
    end = next_month(start)
    return f"{start.isoformat()}T00:00:00", f"{end.isoformat()}T00:00:00"
