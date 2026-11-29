-- A tip larger than the whole bill is a data error. A few odd rows are a warning;
-- more than 100 fails the build.
{{ config(severity='error', warn_if='>0', error_if='>100') }}

select trip_id, tip_amount, total_amount
from {{ ref('fct_trips') }}
where tip_amount > total_amount
