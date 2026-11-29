import json

import pytest

from taxi_pipeline.quality import (
    QualityGateError,
    ReconciliationError,
    build_quality_report,
    enforce_quality_gate,
    parse_report,
    reconcile,
    report_row,
)


def make_report(**overrides):
    args = {
        "year_month": 202401,
        "input_rows": 1010,
        "deduplicated_rows": 1000,
        "reason_counts": {None: 950, "non_positive_distance": 30, "negative_amount": 20},
        "max_reject_rate": 0.10,
    }
    args.update(overrides)
    return build_quality_report(**args)


def test_report_counts():
    report = make_report()
    assert report["duplicates_removed"] == 10
    assert report["output_rows"] == 950
    assert report["rejected_rows"] == 50
    assert report["reject_rate"] == 0.05
    assert report["rejected_by_reason"] == {"negative_amount": 20, "non_positive_distance": 30}
    assert report["passed"] is True
    enforce_quality_gate(report)  # does not raise


def test_quality_gate_fails_above_limit():
    report = make_report(max_reject_rate=0.01)
    assert report["passed"] is False
    with pytest.raises(QualityGateError, match="5.00%"):
        enforce_quality_gate(report)


def test_counts_that_do_not_add_up_are_rejected():
    with pytest.raises(ReconciliationError):
        make_report(deduplicated_rows=999)


def test_empty_source_fails():
    with pytest.raises(QualityGateError):
        make_report(input_rows=0, deduplicated_rows=0, reason_counts={})


def test_unknown_reason_is_an_error():
    with pytest.raises(ValueError, match="made_up"):
        make_report(reason_counts={None: 999, "made_up": 1})


def test_reconcile():
    reconcile(100, load_job=100, table=100)
    with pytest.raises(ReconciliationError, match="table=99"):
        reconcile(100, load_job=100, table=99)


def test_report_round_trip():
    report = make_report()
    assert parse_report("\n" + json.dumps(report) + "\n") == report
    row = report_row(report)
    assert json.loads(row["rejected_by_reason"]) == report["rejected_by_reason"]
    assert set(row) >= {"year_month", "output_rows", "passed", "processed_at"}
