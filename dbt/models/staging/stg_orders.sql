select
    order_id,
    customer_id,
    order_ts,
    cast(order_ts as date)  as order_date,
    status                  as order_status,
    created_at,
    updated_at,
    is_deleted
from {{ source('raw', 'orders') }}
