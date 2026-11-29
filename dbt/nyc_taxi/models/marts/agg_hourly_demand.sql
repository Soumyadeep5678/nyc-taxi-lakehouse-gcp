-- Average trips per hour, by day of week: when is demand highest?
select
    d.day_of_week,
    d.is_weekend,
    f.pickup_hour,
    count(*) as trips,
    round(count(*) / count(distinct f.pickup_date), 1) as avg_trips_per_day,
    round(avg(f.trip_duration_min), 1) as avg_duration_min,
    round(avg(f.avg_speed_mph), 1) as avg_speed_mph
from {{ ref('fct_trips') }} as f
inner join {{ ref('dim_date') }} as d
    on f.pickup_date = d.date_day
group by d.day_of_week, d.is_weekend, f.pickup_hour
