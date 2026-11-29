"""Data-quality report, quality gate and row-count reconciliation.

Pure Python on purpose: it is unit-tested without Spark, and shared by the Spark job
and both loaders.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import datetime, timezone

# Rules are applied in this order; a row is tagged with the FIRST rule it breaks.
REJECT_REASONS: tuple[str, ...] = (
    "missing_timestamp",
    "pickup_outside_month",
    "non_positive_duration",
    "duration_over_6h",
    "non_positive_distance",
    "distance_over_200mi",
    "negative_amount",
    "total_over_1000",
    "unknown_zone_id",
)


class QualityGateError(RuntimeError):
    """Too many rows were rejected: the month is not published."""


class ReconciliationError(RuntimeError):
    """Row counts disagree between pipeline stages."""


def build_quality_report(
    year_month: int,
    input_rows: int,
    deduplicated_rows: int,
    reason_counts: Mapping[str | None, int],
    max_reject_rate: float,
) -> dict:
    """Summarise one month. ``reason_counts[None]`` holds the rows that passed."""
    if input_rows <= 0:
        raise QualityGateError(f"{year_month}: the source file has no rows")
    unknown = set(reason_counts) - set(REJECT_REASONS) - {None}
    if unknown:
        raise ValueError(f"unknown reject reasons: {sorted(unknown)}")

    output_rows = int(reason_counts.get(None, 0))
    rejected = {reason: int(n) for reason, n in reason_counts.items() if reason is not None and n}
    rejected_rows = sum(rejected.values())
    if output_rows + rejected_rows != deduplicated_rows:
        raise ReconciliationError(
            f"{year_month}: passed ({output_rows}) + rejected ({rejected_rows}) "
            f"!= rows after dedup ({deduplicated_rows})"
        )

    reject_rate = rejected_rows / deduplicated_rows if deduplicated_rows else 0.0
    return {
        "year_month": year_month,
        "input_rows": input_rows,
        "duplicates_removed": input_rows - deduplicated_rows,
        "rejected_rows": rejected_rows,
        "rejected_by_reason": dict(sorted(rejected.items())),
        "output_rows": output_rows,
        "reject_rate": round(reject_rate, 6),
        "max_reject_rate": max_reject_rate,
        "passed": reject_rate <= max_reject_rate,
        "processed_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
    }


def enforce_quality_gate(report: Mapping) -> None:
    if not report["passed"]:
        raise QualityGateError(
            f"{report['year_month']}: reject rate {report['reject_rate']:.2%} is above the "
            f"limit of {report['max_reject_rate']:.2%}. Rejected: {report['rejected_by_reason']}"
        )


def reconcile(expected: int, **actual: int) -> None:
    """Raise unless every actual count equals ``expected``."""
    mismatches = {name: count for name, count in actual.items() if count != expected}
    if mismatches:
        details = ", ".join(f"{name}={count}" for name, count in mismatches.items())
        raise ReconciliationError(f"expected {expected} rows, got {details}")


def parse_report(text: str) -> dict:
    """Read the report written by the Spark job (one JSON object per line)."""
    for line in text.splitlines():
        if line.strip():
            return json.loads(line)
    raise ValueError("quality report is empty")


def report_row(report: Mapping) -> dict:
    """Flatten a report into one warehouse row (DuckDB or BigQuery)."""
    return {
        "year_month": report["year_month"],
        "input_rows": report["input_rows"],
        "duplicates_removed": report["duplicates_removed"],
        "rejected_rows": report["rejected_rows"],
        "output_rows": report["output_rows"],
        "reject_rate": report["reject_rate"],
        "rejected_by_reason": json.dumps(report["rejected_by_reason"], sort_keys=True),
        "passed": report["passed"],
        "processed_at": report["processed_at"],
    }
