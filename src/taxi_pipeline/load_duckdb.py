"""Local warehouse: load one clean month into DuckDB (stands in for BigQuery)."""

from __future__ import annotations

import logging
from pathlib import Path

import duckdb

from taxi_pipeline.config import YearMonth
from taxi_pipeline.quality import parse_report, reconcile, report_row

log = logging.getLogger(__name__)

QUALITY_DDL = """
create table if not exists raw.quality_reports (
    year_month integer,
    input_rows bigint,
    duplicates_removed bigint,
    rejected_rows bigint,
    output_rows bigint,
    reject_rate double,
    rejected_by_reason varchar,
    passed boolean,
    processed_at timestamp
)
"""


def read_local_report(quality_dir: Path) -> dict:
    parts = sorted(p for p in quality_dir.glob("part-*") if not p.name.endswith(".crc"))
    if not parts:
        raise FileNotFoundError(f"no quality report in {quality_dir}: run the transform step first")
    return parse_report(parts[0].read_text())


def load_month(db_path: Path, clean_dir: Path, quality_dir: Path, ym: YearMonth) -> dict:
    """Replace month ``ym`` in ``raw.trips_clean`` and check the row count.

    Delete + insert run in one transaction, so a failed load leaves the old data in place.
    """
    files = [str(p) for p in sorted(clean_dir.glob("*.parquet"))]
    if not files:
        raise FileNotFoundError(f"no Parquet files in {clean_dir}: run the transform step first")
    report = read_local_report(quality_dir)

    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db_path))
    try:
        con.execute("create schema if not exists raw")
        con.execute(
            "create table if not exists raw.trips_clean as select * from read_parquet($files) limit 0",
            {"files": files},
        )
        con.execute(QUALITY_DDL)

        con.execute("begin transaction")
        try:
            con.execute("delete from raw.trips_clean where year_month = ?", [ym.as_int])
            con.execute(
                "insert into raw.trips_clean by name select * from read_parquet($files)",
                {"files": files},
            )
            (loaded,) = con.execute(
                "select count(*) from raw.trips_clean where year_month = ?", [ym.as_int]
            ).fetchone()
            reconcile(expected=report["output_rows"], warehouse=loaded)

            row = report_row(report)
            con.execute("delete from raw.quality_reports where year_month = ?", [ym.as_int])
            con.execute(
                f"insert into raw.quality_reports ({', '.join(row)}) values ({', '.join('?' for _ in row)})",
                list(row.values()),
            )
            con.execute("commit")
        except Exception:
            con.execute("rollback")
            raise
    finally:
        con.close()

    log.info("Loaded %s rows for %s into %s", loaded, ym.label, db_path)
    return {"month": ym.label, "rows_loaded": loaded, "expected": report["output_rows"]}
