-- Reconciliation: every clean row that was loaded must reach the fact table, no more, no less.
with raw_rows as (
    select count(*) as n from {{ source('raw', 'trips_clean') }}
),
fact_rows as (
    select count(*) as n from {{ ref('fct_trips') }}
)
select raw_rows.n as raw_count, fact_rows.n as fact_count
from raw_rows cross join fact_rows
where raw_rows.n != fact_rows.n
