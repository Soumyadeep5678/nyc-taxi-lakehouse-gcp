# Interview notes

Short answers to the questions this project usually gets. Say them in your own words.

**Walk me through the pipeline.**
TLC publishes one Parquet file per month. I land it in Cloud Storage, clean it with PySpark
on Dataproc Serverless, and load the clean month into one BigQuery partition. dbt then builds
a star schema with tests, and Looker Studio reads the aggregate tables. Airflow runs it
monthly, and Terraform creates the cloud resources.

**Why Spark and not just SQL in BigQuery?**
For 3 million rows a month, BigQuery SQL alone would work. I used Spark to clean the data
before it reaches the warehouse, as you would for files too large or too messy to load
directly, and to show the lake → warehouse pattern. In production I would weigh the cost:
an ELT approach (load raw into BigQuery, clean with dbt) is simpler at this size.

**How do you make it safe to re-run?**
Every step is idempotent. Downloads skip finished files and use an atomic rename. Spark
overwrites the month's output folder. The BigQuery load uses `WRITE_TRUNCATE` on the
partition decorator `trips_clean$YYYYMM`, so it replaces exactly one month. dbt rebuilds
tables from source.

**How do you know no rows were lost?**
Reconciliation at three points: Spark's clean count must equal the load job's output rows
and the rows in the partition, or the load fails. A dbt test then checks raw against fact.
Inside Spark, passed + rejected must equal the rows after deduplication.

**What happens with bad data?**
Each bad row is tagged with the first rule it breaks and written to `quarantine/`. The month
gets a quality report. If more than 10% of rows are rejected, the gate stops the month from
being published, because a jump like that usually means the source format changed.

**Why partition by day and cluster by zone?**
Dashboard queries filter on a date range and often on a zone. Partitioning lets BigQuery skip
whole days; clustering sorts data inside each partition so it reads fewer blocks for one zone.
My benchmark measured the difference: _X GB → Y MB_ for a one-week, one-zone query.

**What would you change at larger scale?**
Incremental dbt models with `merge` on `trip_id`, and Dataplex for cataloguing, lineage and
policy tags. If trips arrived live, Pub/Sub → Dataflow streaming into the same tables.

**What was hard?**
_Pick one real problem you hit while building it, for example TLC's changing column names
(`Airport_fee` vs `airport_fee`), trips from the wrong month inside a file, time zones in
PySpark, or the free-trial vCPU limit with Dataproc._
