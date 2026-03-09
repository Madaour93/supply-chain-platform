-- Silver: Performance fournisseurs par période

{{ config(materialized='table', schema='silver') }}

WITH orders AS (
    SELECT * FROM {{ ref('int_orders_enriched') }}
),

daily_perf AS (
    SELECT
        supplier,
        DATE_TRUNC('day', created_at)::date AS period_date,
        COUNT(*)                              AS total_orders,
        SUM(CASE WHEN is_delayed THEN 1 ELSE 0 END) AS delayed_orders,
        AVG(CASE WHEN is_delayed THEN delay_days ELSE 0 END) AS avg_delay_days
    FROM orders
    WHERE supplier IS NOT NULL
    GROUP BY 1, 2
)

SELECT
    supplier,
    period_date,
    total_orders,
    delayed_orders,
    ROUND(
        ((total_orders - delayed_orders)::numeric / NULLIF(total_orders, 0)) * 100,
        2
    ) AS on_time_rate,
    ROUND(avg_delay_days::numeric, 2) AS avg_delay_days,
    NOW() AS computed_at
FROM daily_perf
ORDER BY period_date DESC, delayed_orders DESC
