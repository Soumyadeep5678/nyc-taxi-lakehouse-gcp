-- Every day that has at least one trip. Day-of-week comes from Spark (1 = Sunday)
-- so this model has no dialect-specific date functions.
select distinct
    pickup_date as date_day,
    extract(year from pickup_date) as year,
    extract(month from pickup_date) as month,
    pickup_day_of_week as day_of_week,
    is_weekend
from {{ ref('stg_trips') }}
