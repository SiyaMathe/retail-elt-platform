select
    product_id,
    sku,
    name                                as product_name,
    category,
    cast(unit_price as decimal(12, 2))  as list_price,
    created_at,
    updated_at,
    is_deleted
from {{ source('raw', 'products') }}
