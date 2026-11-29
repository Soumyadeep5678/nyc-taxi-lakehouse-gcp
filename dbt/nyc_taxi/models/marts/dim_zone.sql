select
    zone_id,
    borough,
    zone_name,
    service_zone,
    zone_id in (1, 132, 138) as is_airport  -- Newark, JFK, LaGuardia
from {{ ref('stg_zones') }}
