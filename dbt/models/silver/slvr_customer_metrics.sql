{{ config(
    materialized='view',
    schema='silver'
) }}

WITH customer_orders AS (
    SELECT
        customer_id,
        sales_order_id AS order_id,
        MIN(order_date) AS order_date,
        SUM(line_total) AS total_amount
    FROM {{ ref('brnz_sales_orders') }}
    GROUP BY customer_id, sales_order_id
)

SELECT
    customer_id,
    COUNT(order_id) AS total_orders,
    SUM(total_amount) AS lifetime_value,
    AVG(total_amount) AS avg_order_value,
    MIN(order_date) AS first_order_date,
    MAX(order_date) AS last_order_date,
    DATEDIFF(day, MIN(order_date), MAX(order_date)) AS customer_tenure_days
FROM customer_orders
GROUP BY customer_id
