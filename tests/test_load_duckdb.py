import json
from datetime import date, datetime

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from taxi_pipeline.config import YearMonth
from taxi_pipeline.load_duckdb import load_month
from taxi_pipeline.quality import ReconciliationError, build_quality_report

JAN = YearMonth(2024, 1)
FEB = YearMonth(2024, 2)


def write_month(lake, ym: YearMonth, n_rows: int, report_rows: int | None = None):
    clean = lake / "clean" / ym.label
    quality = lake / "quality" / ym.label
    clean.mkdir(parents=True)
    quality.mkdir(parents=True)
    table = pa.table(
        {
            "trip_id": [f"{ym.label}-{i}" for i in range(n_rows)],
            "year_month": [ym.as_int] * n_rows,
            "pickup_date": [date(ym.year, ym.month, 1)] * n_rows,
            "pickup_ts": [datetime(ym.year, ym.month, 1, 8)] * n_rows,
            "total_amount": [10.0] * n_rows,
        }
    )
    pq.write_table(table, clean / "part-00000.parquet")
    report = build_quality_report(ym.as_int, n_rows, n_rows, {None: n_rows}, 0.1)
    if report_rows is not None:  # simulate a report that disagrees with the files
        report["output_rows"] = report_rows
    (quality / "part-00000.txt").write_text(json.dumps(report) + "\n")
    return clean, quality


def count(db, ym):
    with duckdb.connect(str(db)) as con:
        return con.execute(
            "select count(*) from raw.trips_clean where year_month = ?", [ym.as_int]
        ).fetchone()[0]


def test_load_is_idempotent_per_month(tmp_path):
    db = tmp_path / "wh.duckdb"
    jan = write_month(tmp_path / "a", JAN, 5)
    feb = write_month(tmp_path / "b", FEB, 3)

    load_month(db, *jan, JAN)
    load_month(db, *feb, FEB)
    load_month(db, *jan, JAN)  # re-run January

    assert count(db, JAN) == 5  # not 10
    assert count(db, FEB) == 3  # untouched
    with duckdb.connect(str(db)) as con:
        reports = con.execute("select year_month, output_rows from raw.quality_reports order by 1").fetchall()
    assert reports == [(202401, 5), (202402, 3)]


def test_reconciliation_failure_rolls_back(tmp_path):
    db = tmp_path / "wh.duckdb"
    load_month(db, *write_month(tmp_path / "ok", JAN, 5), JAN)

    bad = write_month(tmp_path / "bad", JAN, 4, report_rows=7)  # report says 7, files have 4
    with pytest.raises(ReconciliationError):
        load_month(db, *bad, JAN)
    assert count(db, JAN) == 5  # the previous good load is still there


def test_missing_inputs_give_clear_errors(tmp_path):
    with pytest.raises(FileNotFoundError, match="transform"):
        load_month(tmp_path / "wh.duckdb", tmp_path / "nope", tmp_path / "nope", JAN)
