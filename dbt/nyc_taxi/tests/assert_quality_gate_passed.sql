-- No month that failed the Spark quality gate may be in the warehouse.
select year_month, reject_rate
from {{ source('raw', 'quality_reports') }}
where not passed
