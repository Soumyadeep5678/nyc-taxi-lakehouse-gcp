select
    cast(payment_type as {{ dbt.type_int() }}) as payment_type,
    payment_type_desc
from {{ ref('payment_types') }}
