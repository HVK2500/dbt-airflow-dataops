-- Business logic validation: due_date and ship_date must not precede order_date
select
    sales_order_id,
    order_detail_id,
    order_date,
    due_date,
    ship_date
from {{ ref('slvr_sales_orders') }}
where (due_date is not null and due_date < order_date)
   or (ship_date is not null and ship_date < order_date)
