-- Fact table, one row per trip.
-- BigQuery: partitioned by day and clustered by zone + payment type, so dashboard queries
-- that filter on a date range and a zone read only the blocks they need.
{{ config(
    partition_by=({'field': 'pickup_date', 'data_type': 'date', 'granularity': 'day'}
                  if target.type == 'bigquery' else none),
    cluster_by=(['pickup_zone_id', 'payment_type'] if target.type == 'bigquery' else none)
) }}

select
    trip_id,
    pickup_date,
    pickup_ts,
    dropoff_ts,
    pickup_hour,
    pickup_zone_id,
    dropoff_zone_id,
    payment_type,
    vendor_id,
    rate_code_id,
    passenger_count,
    trip_distance_mi,
    trip_duration_min,
    avg_speed_mph,
    fare_amount,
    extra,
    mta_tax,
    tip_amount,
    tolls_amount,
    improvement_surcharge,
    congestion_surcharge,
    airport_fee,
    total_amount,
    tip_pct
from {{ ref('stg_trips') }}
