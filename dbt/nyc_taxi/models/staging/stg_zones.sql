select
    cast(LocationID as {{ dbt.type_int() }}) as zone_id,
    Borough as borough,
    Zone as zone_name,
    service_zone
from {{ ref('taxi_zone_lookup') }}
