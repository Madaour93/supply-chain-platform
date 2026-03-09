-- Gold: Alertes de stock et prévisions de rupture

{{ config(materialized='table', schema='gold') }}

WITH latest_stock AS (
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

current_stock AS (
    SELECT * FROM latest_stock WHERE rn = 1
),

products AS (
    SELECT * FROM bronze.products
),

avg_daily_sales AS (
    SELECT
        sku,
        ROUND(AVG(daily_qty)::numeric, 2) AS avg_daily_sales
    FROM (
        SELECT
            sku,
            DATE_TRUNC('day', created_at)::date AS sale_date,
            SUM(quantity) AS daily_qty
        FROM {{ ref('int_orders_enriched') }}
        WHERE status NOT IN ('cancelled')
          AND created_at >= NOW() - INTERVAL '30 days'
        GROUP BY 1, 2
    ) daily
    GROUP BY 1
),

stock_with_forecast AS (
    SELECT
        cs.sku,
        cs.warehouse,
        cs.stock_level,
        p.name AS product_name,
        p.min_stock,
        p.reorder_point,
        p.lead_time_days,
        p.unit_price,
        COALESCE(ads.avg_daily_sales, 1) AS avg_daily_sales,

        -- Jours avant rupture
        CASE
            WHEN COALESCE(ads.avg_daily_sales, 1) > 0
            THEN FLOOR(cs.stock_level / COALESCE(ads.avg_daily_sales, 1))::integer
            ELSE 999
        END AS days_until_rupture,

        -- Niveau d'alerte
        CASE
            WHEN cs.stock_level = 0                               THEN 'RUPTURE'
            WHEN cs.stock_level < p.min_stock                     THEN 'CRITIQUE'
            WHEN cs.stock_level < p.reorder_point                 THEN 'ATTENTION'
            ELSE 'OK'
        END AS alert_level,

        -- Quantité recommandée à commander
        GREATEST(0, p.reorder_point - cs.stock_level +
            CEIL(COALESCE(ads.avg_daily_sales, 1) * p.lead_time_days)::integer
        ) AS recommended_order_qty

    FROM current_stock cs
    JOIN products p ON cs.sku = p.sku
    LEFT JOIN avg_daily_sales ads ON cs.sku = ads.sku
)

SELECT
    sku,
    warehouse,
    product_name,
    stock_level,
    avg_daily_sales,
    days_until_rupture,
    alert_level,
    recommended_order_qty,
    min_stock,
    reorder_point,
    lead_time_days,
    unit_price,
    NOW() AS computed_at
FROM stock_with_forecast
ORDER BY
    CASE alert_level
        WHEN 'RUPTURE'  THEN 1
        WHEN 'CRITIQUE' THEN 2
        WHEN 'ATTENTION'THEN 3
        ELSE 4
    END,
    days_until_rupture ASC
