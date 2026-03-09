-- Bronze: Vue sur les commandes brutes
-- Aucune transformation, juste une vue propre sur la couche brute

{{ config(materialized='view', schema='bronze') }}

SELECT
    order_id,
    sku,
    product_name,
    quantity,
    unit_price,
    status,
    supplier,
    destination,
    warehouse,
    created_at::timestamp AS created_at,
    eta::timestamp         AS eta,
    ingested_at
FROM bronze.raw_orders
WHERE order_id IS NOT NULL
  AND sku IS NOT NULL
