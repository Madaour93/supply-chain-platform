{{ config(materialized='table', schema='gold') }}

WITH daily_orders AS (
    SELECT
        DATE_TRUNC('day', created_at)::DATE AS kpi_date,
        COUNT(*)                             AS total_orders,
        SUM(CASE WHEN is_delayed  THEN 1 ELSE 0 END)  AS delayed_orders,
        SUM(CASE WHEN is_delivered THEN 1 ELSE 0 END) AS delivered_orders,
        SUM(total_amount)                    AS total_revenue,
        COUNT(DISTINCT sku)                  AS distinct_skus,
        COUNT(DISTINCT supplier)             AS distinct_suppliers
    FROM {{ ref('dim_orders') }}
    GROUP BY 1
),

daily_stock AS (
    SELECT
        DATE_TRUNC('day', event_timestamp)::DATE AS stock_date,
        AVG(stock_level)                          AS avg_stock_level,
        SUM(CASE WHEN stock_level = 0 THEN 1 ELSE 0 END) AS stockout_count
    FROM {{ ref('stg_stock_events') }}
    WHERE event_type = 'daily_snapshot'
    GROUP BY 1
)

SELECT
    o.kpi_date,
    o.total_orders,
    o.delayed_orders,
    o.delivered_orders,
    ROUND(
        (o.total_orders - o.delayed_orders)::NUMERIC
        / NULLIF(o.total_orders, 0) * 100, 2
    )                                         AS otd_rate_pct,
    ROUND(o.total_revenue::NUMERIC, 2)         AS total_revenue,
    o.distinct_skus,
    o.distinct_suppliers,
    COALESCE(s.avg_stock_level, 0)             AS avg_stock_level,
    COALESCE(s.stockout_count, 0)              AS stockout_count,
    NOW()                                      AS computed_at
FROM daily_orders o
LEFT JOIN daily_stock s ON s.stock_date = o.kpi_date
ORDER BY kpi_date DESC
