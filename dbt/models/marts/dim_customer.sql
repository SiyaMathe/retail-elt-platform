{{ config(contract={'enforced': true}) }}

-- SCD Type 2 customer dimension built from the snapshot.
-- The first version of each customer is back-dated to 1900-01-01 so that orders placed before
-- the customer was first snapshotted still join to a version (no orphaned facts).
with versions as (
    select
        *,
        row_number() over (partition by customer_id order by dbt_valid_from) as version_number
    from {{ ref('customers_snapshot') }}
)

select
    {{ surrogate_key(['customer_id', 'dbt_valid_from']) }}          as customer_sk,
    cast(customer_id as integer)                                    as customer_id,
    cast(first_name || ' ' || last_name as {{ dbt.type_string() }}) as customer_name,
    email,
    city,
    country_code,
    segment,
    is_deleted,
    cast(version_number as integer)                                 as version_number,
    case when version_number = 1 then cast('1900-01-01' as timestamp)
         else dbt_valid_from end                                    as valid_from,
    dbt_valid_to                                                    as valid_to,
    dbt_valid_to = cast('9999-12-31' as timestamp)                  as is_current
from versions
