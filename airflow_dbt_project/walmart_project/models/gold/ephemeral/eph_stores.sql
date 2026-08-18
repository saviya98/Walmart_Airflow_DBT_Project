{{ config(
    materialized='ephemeral'
) }}

SELECT
    DISTINCT
    store_id,
    store_name,
    store_city,
    store_province,
    store_country,
    store_is_active,
    store_created_timestamp,
    store_updated_timestamp,
    store_processed_at,
    current_timestamp() AS stores_gold_processed_at
FROM 
    {{ ref('obt_b')}}
 
