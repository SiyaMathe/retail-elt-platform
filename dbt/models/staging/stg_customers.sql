select
    customer_id,
    first_name,
    last_name,
    lower(trim(email))  as email,
    city,
    country             as country_code,
    segment,
    created_at,
    updated_at,
    is_deleted
from {{ source('raw', 'customers') }}
