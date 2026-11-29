-- Daily trips and revenue by pickup borough: the main dashboard table.
select
    f.pickup_date,
    z.borough as pickup_borough,
    count(*) as trips,
    round(sum(f.total_amount), 2) as revenue_usd,
    round(avg(f.fare_amount), 2) as avg_fare_usd,
    round(avg(f.trip_distance_mi), 2) as avg_distance_mi,
    round(avg(f.trip_duration_min), 1) as avg_duration_min,
    round(avg(f.tip_pct), 1) as avg_card_tip_pct
from {{ ref('fct_trips') }} as f
inner join {{ ref('dim_zone') }} as z
    on f.pickup_zone_id = z.zone_id
group by f.pickup_date, z.borough
