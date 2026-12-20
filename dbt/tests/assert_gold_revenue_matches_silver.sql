-- Business logic reconciliation: total revenue in gold daily summary must match silver sales orders
with silver_total as (
    select coalesce(sum(line_total), 0) as total_rev
    from {{ ref('slvr_sales_orders') }}
),
gold_total as (
    select coalesce(sum(total_revenue), 0) as total_rev
    from {{ ref('gld_sales_summary') }}
)
select
    s.total_rev as silver_revenue,
    g.total_rev as gold_revenue,
    abs(s.total_rev - g.total_rev) as diff
from silver_total s
cross join gold_total g
where abs(s.total_rev - g.total_rev) > 0.01
