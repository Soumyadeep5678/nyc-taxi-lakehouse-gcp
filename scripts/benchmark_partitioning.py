"""Measure how much partitioning + clustering saves on a typical dashboard query.

Compares ``fct_trips`` (partitioned by day, clustered by zone) with an unpartitioned copy.
The result is the "X GB -> Y MB scanned" number for the README and the resume.

    python scripts/benchmark_partitioning.py --create-copy   # once (one full scan of fct_trips)
    python scripts/benchmark_partitioning.py --execute       # dry run + real run, prints a table

Dry runs are free. ``--execute`` runs each query once; both are small.
"""

from __future__ import annotations

import argparse
import os

from google.cloud import bigquery

# One week of trips from JFK (zone 132), grouped by day: a typical dashboard tile.
QUERY = """
select pickup_date, count(*) as trips, round(sum(total_amount), 2) as revenue
from `{table}`
where pickup_date between '{start}' and '{end}'
  and pickup_zone_id = 132
group by pickup_date
order by pickup_date
"""


def human(n: int | None) -> str:
    if n is None:
        return "n/a"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


def measure(client: bigquery.Client, table: str, start: str, end: str, execute: bool) -> dict:
    sql = QUERY.format(table=table, start=start, end=end)
    dry = client.query(sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False))
    result = {"table": table, "dry_run_bytes": dry.total_bytes_processed, "billed_bytes": None}
    if execute:
        job = client.query(sql, job_config=bigquery.QueryJobConfig(use_query_cache=False))
        job.result()
        result["billed_bytes"] = job.total_bytes_billed
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("--project", default=os.environ.get("GCP_PROJECT_ID"))
    parser.add_argument("--dataset", default=os.environ.get("BQ_ANALYTICS_DATASET", "nyc_taxi_analytics"))
    parser.add_argument("--start", default="2024-01-08")
    parser.add_argument("--end", default="2024-01-14")
    parser.add_argument("--create-copy", action="store_true", help="create the unpartitioned copy")
    parser.add_argument("--execute", action="store_true", help="also run the queries for billed bytes")
    args = parser.parse_args()
    if not args.project:
        raise SystemExit("set GCP_PROJECT_ID or pass --project")

    client = bigquery.Client(project=args.project)
    optimized = f"{args.project}.{args.dataset}.fct_trips"
    baseline = f"{args.project}.{args.dataset}.fct_trips_unpartitioned"
    if args.create_copy:
        client.query(f"create or replace table `{baseline}` as select * from `{optimized}`").result()
        print(f"Created {baseline}")

    rows = [measure(client, t, args.start, args.end, args.execute) for t in (baseline, optimized)]
    print("\n| Table | Estimated scan (dry run) | Billed |")
    print("| --- | --- | --- |")
    for r in rows:
        print(f"| `{r['table'].split('.')[-1]}` | {human(r['dry_run_bytes'])} | {human(r['billed_bytes'])} |")
    base, opt = (r["billed_bytes"] or r["dry_run_bytes"] for r in rows)
    if base:
        print(f"\nScanned {100 * (1 - opt / base):.0f}% less data.")
    print("Note: dry runs count partition pruning only; clustering savings show in billed bytes.")


if __name__ == "__main__":
    main()
