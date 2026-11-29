# NYC Taxi Lakehouse on Google Cloud

[![CI](https://github.com/YOUR_GITHUB_USERNAME/nyc-taxi-lakehouse-gcp/actions/workflows/ci.yml/badge.svg)](https://github.com/YOUR_GITHUB_USERNAME/nyc-taxi-lakehouse-gcp/actions/workflows/ci.yml)

A batch data pipeline that turns the public NYC yellow-taxi trip records into a tested star
schema in BigQuery: **Cloud Storage → PySpark on Dataproc Serverless → BigQuery → dbt →
Looker Studio**, scheduled with Airflow and provisioned with Terraform.

The same code also runs **entirely on a laptop** (local Spark + DuckDB), and CI runs the full
pipeline end to end on every push.

## Results

| Measure | Value |
| --- | --- |
| Months processed | _fill in, e.g. 2024-01 to 2024-12_ |
| Raw rows in → clean rows out | _fill in from `raw.quality_reports`_ |
| Rows rejected by quality rules | _fill in_ (top reason: _fill in_) |
| Bytes scanned by a dashboard query, unpartitioned → partitioned + clustered | _fill in from `make benchmark`_ |
| dbt data tests | 22, all passing |
| Cost of one month on Dataproc Serverless + BigQuery | _fill in from the billing report_ |

On the bundled synthetic month (`make demo`, 50,500 rows): 500 duplicates removed,
1,335 rows (2.7%) rejected for 5 reasons, 48,665 clean rows loaded, and the same 48,665
rows reach `fct_trips`.

## Architecture

```mermaid
flowchart LR
    TLC["NYC TLC<br/>Parquet files"] -->|ingest.py<br/>atomic download| RAW["GCS: raw/"]
    RAW -->|spark_job.py on<br/>Dataproc Serverless| CLEAN["GCS: clean/"]
    RAW -.->|rejected rows| Q["GCS: quarantine/"]
    CLEAN --> REP["GCS: quality/<br/>JSON report"]
    CLEAN -->|load_bigquery.py<br/>replace 1 partition<br/>+ row-count check| BQRAW[("BigQuery<br/>nyc_taxi_raw")]
    BQRAW -->|dbt build<br/>models + 22 tests| BQA[("BigQuery<br/>nyc_taxi_analytics")]
    BQA --> LS["Looker Studio<br/>dashboard"]
    AF["Airflow DAG<br/>(monthly)"] -.orchestrates.-> RAW & CLEAN & BQRAW & BQA
```

| Layer | Local mode | Cloud mode |
| --- | --- | --- |
| Data lake | `data/lake/` | Cloud Storage bucket |
| Spark | local PySpark | Dataproc Serverless (no cluster to manage) |
| Warehouse | DuckDB file | BigQuery |
| Transformations | dbt (`dbt-duckdb`) | dbt (`dbt-bigquery`) |
| Orchestration | Airflow in Docker | Airflow in Docker or Cloud Composer |

## What it does

- **Ingestion**: downloads each month with retries and an atomic rename, so an interrupted
  download never looks complete. It checks that the file really is Parquet and skips files
  already landed.
- **Cleaning in PySpark**: normalises TLC's drifting column names and types, removes
  duplicate trips, and joins the zone lookup with a broadcast join. It then tags every bad
  row with the first rule it breaks:

  | Rule | Why |
  | --- | --- |
  | `missing_timestamp` | no pickup or drop-off time |
  | `pickup_outside_month` | TLC files contain trips from other months and years |
  | `non_positive_duration` | drop-off at or before pickup (meter clock errors) |
  | `duration_over_6h` | meter left running |
  | `non_positive_distance` | zero-mile trips |
  | `distance_over_200mi` | GPS errors |
  | `negative_amount` | refunds and voids |
  | `total_over_1000` | data-entry errors |
  | `unknown_zone_id` | zone not in the lookup |

- **Quality gate**: every month gets a JSON report (rows in, duplicates, rejects by reason).
  If more than 10% of rows are rejected (`MAX_REJECT_RATE`), the month is **not
  published**. Rejected rows go to `quarantine/` for debugging.
- **Idempotent loads**: a month is loaded into its own BigQuery partition
  (`trips_clean$202401`) with `WRITE_TRUNCATE`. Re-running January replaces January and never
  touches February. In DuckDB, the delete and insert run in one transaction.
- **Reconciliation**: the load fails if Spark's clean row count, the load job's row count
  and the rows now in the table do not all match. A dbt test checks raw against fact as well.
- **dbt star schema**: `fct_trips` (partitioned by day, clustered by zone and payment type),
  `dim_zone`, `dim_date` and `dim_payment_type`, plus dashboard tables `agg_daily_borough`
  and `agg_hourly_demand`. 22 data tests cover uniqueness, nulls, foreign keys, accepted
  values, reconciliation, and a warn-then-fail threshold test.
- **Cost guardrails**: dbt's `maximum_bytes_billed` is set to 20 GB, Dataproc uses its
  smallest shape, and a lifecycle rule deletes quarantine files after 30 days.
- **Infrastructure as code**: Terraform creates the bucket, datasets, a least-privilege
  service account, and a private subnet for Dataproc.
- **CI**: GitHub Actions runs ruff, 41 unit tests (including Spark), the full pipeline on
  synthetic data, and `terraform validate`.

## Quick start (no cloud account needed)

Needs Python 3.10–3.12 and Java 17 (`java -version`).

```bash
git clone https://github.com/YOUR_GITHUB_USERNAME/nyc-taxi-lakehouse-gcp.git
cd nyc-taxi-lakehouse-gcp
make setup                 # creates .venv and installs everything
make demo                  # synthetic month -> Spark -> DuckDB -> dbt build
make test                  # 41 tests
```

Then explore the warehouse:

```bash
.venv/bin/python -c "import duckdb; print(duckdb.connect('data/warehouse/nyc_taxi.duckdb').sql('select * from analytics.agg_daily_borough order by trips desc limit 5'))"
```

Real TLC data, still local (about 50 MB and 3 million rows per month):

```bash
make run MONTHS=2024-01:2024-03
```

## Run it on Google Cloud

1. **Create a project** and sign in:
   ```bash
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project YOUR_PROJECT_ID
   ```
2. **Create the infrastructure** (bucket, datasets, service account, subnet):
   ```bash
   cp terraform/terraform.tfvars.example terraform/terraform.tfvars   # edit the values
   make tf-init tf-apply
   terraform -chdir=terraform output -raw env_file_lines >> .env
   ```
3. **Run the pipeline** for a few months:
   ```bash
   make run MONTHS=2024-01:2024-03
   ```
4. **Measure partitioning**, then copy the table into the Results section above:
   ```bash
   make benchmark
   ```
5. **Build the dashboard**: see [docs/dashboard.md](docs/dashboard.md).
6. **Clean up** when you are done: `make tf-destroy`.

> **Free-trial note:** free-trial accounts have a low vCPU limit, and the smallest Dataproc
> Serverless batch uses 12 vCPUs (one driver and two executors, 4 vCPUs each). If the batch
> fails with a CPU quota error, either upgrade to a paid account (your free credit stays), or
> set `SPARK_ENGINE=local` in `.env`. Spark then runs on your laptop, and the results are
> uploaded to the bucket and loaded into BigQuery as usual.

## Orchestration with Airflow

```bash
make airflow-up            # builds an Airflow image with Java and dbt; http://localhost:8080
```

The `nyc_taxi_monthly` DAG runs `ingest → spark_clean → load_warehouse → dbt_build` at 06:00
UTC on the 1st of each month. It processes the month two months back, because TLC publishes
with a delay. Each task calls the same CLI you run by hand, and every step is idempotent, so
a failed run can be cleared and re-run safely. Set `PIPELINE_MODE=gcp` in `.env` to drive
the cloud pipeline. The same DAG file works on Cloud Composer.

## Project layout

```
src/taxi_pipeline/
  config.py          settings, months, lake layout (local folder or gs://)
  ingest.py          download TLC files, upload to GCS
  transforms.py      PySpark functions: schema, dedup, zone join, quality rules
  spark_job.py       the Spark job (same file runs locally and on Dataproc)
  quality.py         quality report, gate, reconciliation (pure Python, unit-tested)
  load_bigquery.py   partition-replace load + reconciliation
  load_duckdb.py     the same for the local warehouse
  dataproc.py        packages the code and submits a Dataproc Serverless batch
  cli.py             python -m taxi_pipeline ingest|transform|load|dbt|run
dbt/nyc_taxi/        staging -> marts, seeds, 22 tests, DuckDB + BigQuery profiles
dags/                Airflow DAG
terraform/           GCS, BigQuery, IAM, VPC for Dataproc
scripts/             synthetic data generator, partitioning benchmark
tests/               41 tests: config, ingest, quality, loaders, Spark rules, end-to-end job
```

## Design decisions

- **Spark computes the calendar columns** (`pickup_date`, `pickup_hour`, day of week), so
  the dbt models use no dialect-specific date functions. The same SQL runs on DuckDB and
  BigQuery.
- **Timestamps stay as recorded.** TLC times are New York wall-clock times with no time
  zone. The Spark session runs in UTC, so they are never shifted.
- **Monthly partitions on the raw table, daily partitions on the fact table.** A load
  replaces exactly one monthly partition, and dashboard queries filter by day.
- **The quality gate fails loudly.** A month with a 30% reject rate usually means the source
  format changed. Publishing it would silently corrupt the dashboards.

## What I would add next

- Incremental dbt models (`merge` on `trip_id`) once there are several years of data
- Data catalog and lineage in Dataplex, with policy tags on sensitive columns
- Streaming ingestion of live trip events through Pub/Sub → Dataflow

## Data

[NYC Taxi & Limousine Commission trip record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
Built by YOUR NAME as a portfolio project. MIT licence.
