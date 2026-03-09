-- Gold: Top 10 fournisseurs avec le plus de retards (30 derniers jours)

{{ config(materialized='table', schema='gold') }}

WITH supplier_perf AS (
    SELECT * FROM {{ ref('int_supplier_performance') }}
    WHERE period_date >= NOW()::date - INTERVAL '30 days'
),

aggregated AS (
    SELECT
        supplier,
        SUM(total_orders)   AS total_orders,
        SUM(delayed_orders) AS delayed_orders,
        ROUND(AVG(on_time_rate)::numeric, 2) AS avg_on_time_rate,
        ROUND(AVG(avg_delay_days)::numeric, 2) AS avg_delay_days
    FROM supplier_perf
    GROUP BY supplier
),

ranked AS (
    SELECT
        supplier,
        total_orders,
        delayed_orders,
        avg_on_time_rate,
        avg_delay_days,
        ROUND((delayed_orders::numeric / NULLIF(total_orders, 0)) * 100, 2) AS delay_rate_pct,
        ROW_NUMBER() OVER (ORDER BY delayed_orders DESC) AS delay_rank
    FROM aggregated
    WHERE total_orders > 0
)

SELECT
    delay_rank,
    supplier,
    total_orders,
    delayed_orders,
    delay_rate_pct,
    avg_on_time_rate,
    avg_delay_days,
    NOW() AS computed_at
FROM ranked
WHERE delay_rank <= 10
