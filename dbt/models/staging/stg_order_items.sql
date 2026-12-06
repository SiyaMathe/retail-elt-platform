select
    order_item_id,
    order_id,
    product_id,
    quantity,
    cast(unit_price as decimal(12, 2))                              as unit_price,
    cast(discount as decimal(4, 2))                                 as discount,
    cast(quantity * unit_price * (1 - discount) as decimal(12, 2))  as line_amount,
    created_at,
    updated_at,
    is_deleted
from {{ source('raw', 'order_items') }}
