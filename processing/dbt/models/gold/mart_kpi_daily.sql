-- Gold: KPIs journaliers pour le dashboard

{{ config(materialized='table', schema='gold') }}

WITH orders AS (
    SELECT * FROM {{ ref('int_orders_enriched') }}
),

stock AS (
    SELECT
        sku,
        warehouse,
        stock_level,
        event_timestamp,
        ROW_NUMBER() OVER (
            PARTITION BY sku, warehouse
            ORDER BY event_timestamp DESC
        ) AS rn
    FROM {{ ref('stg_stock_events') }}
),

latest_stock AS (
    SELECT * FROM stock WHERE rn = 1
),

products AS (
    SELECT * FROM bronze.products
),

daily_orders AS (
    SELECT
        DATE_TRUNC('day', created_at)::date AS kpi_date,
        COUNT(*)                              AS total_orders,
        SUM(CASE WHEN is_delayed THEN 1 ELSE 0 END) AS delayed_orders,
        ROUND(
            ((COUNT(*) - SUM(CASE WHEN is_delayed THEN 1 ELSE 0 END))::numeric
             / NULLIF(COUNT(*), 0)) * 100, 2
        ) AS otd_rate,
        ROUND(AVG(EXTRACT(EPOCH FROM (eta - created_at)) / 86400)::numeric, 2) AS avg_lead_time
    FROM orders
    GROUP BY 1
),

stock_kpis AS (
    SELECT
        NOW()::date AS kpi_date,
        SUM(s.stock_level * p.unit_price)  AS total_stock_value,
        SUM(CASE WHEN s.stock_level < p.min_stock THEN 1 ELSE 0 END) AS low_stock_skus,
        SUM(CASE WHEN s.stock_level = 0        THEN 1 ELSE 0 END) AS rupture_skus
    FROM latest_stock s
    JOIN products p ON s.sku = p.sku
)

SELECT
    d.kpi_date,
    d.total_orders,
    d.delayed_orders,
    d.otd_rate,
    d.avg_lead_time,
    COALESCE(sk.total_stock_value, 0) AS total_stock_value,
    COALESCE(sk.low_stock_skus, 0)    AS low_stock_skus,
    COALESCE(sk.rupture_skus, 0)      AS rupture_skus,
    NOW() AS computed_at
FROM daily_orders d
LEFT JOIN stock_kpis sk ON d.kpi_date = sk.kpi_date
ORDER BY d.kpi_date DESC
