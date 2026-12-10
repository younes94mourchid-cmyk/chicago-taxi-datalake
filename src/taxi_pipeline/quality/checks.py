"""Lightweight data-quality framework.

Each check produces a ``CheckResult``. Checks marked ``blocking`` make the job
fail (and therefore the Airflow task), so bad data never reaches downstream
layers. All results are persisted as a JSON report in the lake.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass
class CheckResult:
    name: str
    passed: bool
    observed: float | int | str | None
    expected: str
    blocking: bool = True


class DataQualityError(RuntimeError):
    pass


def check_not_empty(df: DataFrame, name: str) -> CheckResult:
    count = df.limit(1).count()
    return CheckResult(f"{name}_not_empty", count > 0, count, "> 0 rows")


def check_unique(df: DataFrame, column: str, name: str) -> CheckResult:
    dupes = df.groupBy(column).count().filter(F.col("count") > 1).count()
    return CheckResult(f"{name}_{column}_unique", dupes == 0, dupes, "0 duplicated keys")


def check_no_nulls(df: DataFrame, columns: list[str], name: str) -> list[CheckResult]:
    row = df.select([F.sum(F.col(c).isNull().cast("long")).alias(c) for c in columns]).first()
    return [CheckResult(f"{name}_{c}_not_null", (row[c] or 0) == 0, row[c] or 0, "0 nulls") for c in columns]


def check_ratio(name: str, numerator: int, denominator: int, minimum: float, blocking: bool = True) -> CheckResult:
    ratio = numerator / denominator if denominator else 0.0
    return CheckResult(name, ratio >= minimum, round(ratio, 4), f">= {minimum}", blocking)


def check_non_negative(df: DataFrame, columns: list[str], name: str) -> list[CheckResult]:
    row = df.select([F.sum((F.col(c) < 0).cast("long")).alias(c) for c in columns]).first()
    return [CheckResult(f"{name}_{c}_non_negative", (row[c] or 0) == 0, row[c] or 0, "0 negative values") for c in columns]


def summarize(results: list[CheckResult]) -> dict:
    return {
        "passed": all(r.passed for r in results if r.blocking),
        "checks": [asdict(r) for r in results],
    }


def enforce(results: list[CheckResult]) -> None:
    failed = [r for r in results if r.blocking and not r.passed]
    if failed:
        lines = ", ".join(f"{r.name} (observed={r.observed}, expected {r.expected})" for r in failed)
        raise DataQualityError(f"{len(failed)} blocking data-quality check(s) failed: {lines}")
