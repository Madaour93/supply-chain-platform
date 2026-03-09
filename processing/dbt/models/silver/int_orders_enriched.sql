-- Silver: Commandes enrichies et nettoyées
-- Calcul des délais, enrichissement avec les produits de référence

{{ config(materialized='table', schema='silver') }}

WITH orders_base AS (
    SELECT * FROM {{ ref('stg_orders') }}
),

products_ref AS (
    SELECT * FROM bronze.products
),

orders_enriched AS (
    SELECT
        o.order_id,
        o.sku,
        COALESCE(p.name, o.product_name)      AS product_name,
        COALESCE(p.category, 'Inconnu')        AS category,
        o.quantity,
        o.unit_price,
        ROUND((o.quantity * o.unit_price)::numeric, 2) AS total_amount,
        o.status,
        o.supplier,
        o.destination,
        o.warehouse,

        -- Indicateurs de retard
        CASE WHEN o.status = 'delayed' THEN TRUE ELSE FALSE END AS is_delayed,
        CASE
            WHEN o.status = 'delayed'
            THEN GREATEST(0, EXTRACT(DAY FROM (NOW() - o.eta))::integer)
            ELSE 0
        END AS delay_days,

        -- Dates
        o.created_at,
        o.eta,
        NOW() AS updated_at

    FROM orders_base o
    LEFT JOIN products_ref p ON o.sku = p.sku
)

SELECT * FROM orders_enriched
