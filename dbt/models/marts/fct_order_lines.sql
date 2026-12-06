{{
    config(
        materialized='incremental',
        unique_key='order_item_id',
        incremental_strategy='delete+insert',
        on_schema_change='fail',
        contract={'enforced': true}
    )
}}

-- Grain: one row per order line.
-- Customer attributes are joined POINT-IN-TIME: each line gets the customer version that was
-- valid when the order was placed, so a customer moving city later doesn't rewrite history.
with lines as (
    select
        i.order_item_id,
        i.order_id,
        o.customer_id,
        i.product_id,
        o.order_ts,
        o.order_date,
        o.order_status,
        i.quantity,
        i.unit_price,
        i.discount,
        i.line_amount,
        (o.is_deleted or i.is_deleted or o.order_status = 'cancelled') as is_void,
        case when o.updated_at > i.updated_at then o.updated_at
             else i.updated_at end                                     as source_updated_at
    from {{ ref('stg_order_items') }} i
    join {{ ref('stg_orders') }} o on o.order_id = i.order_id
)

select
    cast(l.order_item_id as integer)  as order_item_id,
    cast(l.order_id as integer)       as order_id,
    c.customer_sk,
    p.product_sk,
    d.date_key                        as order_date_key,
    l.order_ts,
    l.order_status,
    cast(l.quantity as integer)       as quantity,
    l.unit_price,
    l.discount,
    l.line_amount,
    l.is_void,
    l.source_updated_at
from lines l
left join {{ ref('dim_customer') }} c
    on c.customer_id = l.customer_id
   and l.order_ts >= c.valid_from
   and l.order_ts <  c.valid_to
left join {{ ref('dim_product') }} p on p.product_id = l.product_id
left join {{ ref('dim_date') }} d on d.date_day = l.order_date
{% if is_incremental() %}
-- Only lines whose item OR order changed since the last build (late changes included).
where l.source_updated_at >= (select max(source_updated_at) from {{ this }})
{% endif %}
