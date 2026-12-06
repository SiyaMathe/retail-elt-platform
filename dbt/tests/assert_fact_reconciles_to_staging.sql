-- The incremental fact must hold exactly the same revenue as a full recompute from staging.
-- Returns a row (= test failure) if the totals drift by more than one cent.
with fact as (
    select sum(line_amount) as total, count(*) as line_count
    from {{ ref('fct_order_lines') }}
),
source as (
    select sum(line_amount) as total, count(*) as line_count
    from {{ ref('stg_order_items') }}
)
select fact.total as fact_total, source.total as source_total,
       fact.line_count as fact_lines, source.line_count as source_lines
from fact cross join source
where abs(fact.total - source.total) > 0.01
   or fact.line_count <> source.line_count
