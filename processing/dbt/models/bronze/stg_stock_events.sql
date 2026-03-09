-- Bronze: Vue sur les événements de stock bruts

{{ config(materialized='view', schema='bronze') }}

SELECT
    event_id,
    sku,
    stock_level,
    warehouse,
    event_type,
    event_timestamp::timestamp AS event_timestamp,
    ingested_at
FROM bronze.raw_stock_events
WHERE event_id IS NOT NULL
  AND sku IS NOT NULL
  AND stock_level >= 0
