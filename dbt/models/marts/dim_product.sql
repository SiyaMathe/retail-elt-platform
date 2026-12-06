{{ config(contract={'enforced': true}) }}

-- Type 1 product dimension: current attributes only (price history lives on the fact lines).
select
    {{ surrogate_key(['product_id']) }}  as product_sk,
    cast(product_id as integer)          as product_id,
    sku,
    product_name,
    category,
    list_price,
    is_deleted                           as is_discontinued
from {{ ref('stg_products') }}
