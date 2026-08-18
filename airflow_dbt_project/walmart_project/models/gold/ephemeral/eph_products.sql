{{ config(
    materialized='ephemeral'
) }}

SELECT
    DISTINCT
    product_id,
    product_name,
    price,
    category,
    brand,
    product_is_active,
    product_created_timestamp,
    product_updated_timestamp,
    product_processed_at,
    current_timestamp() AS product_gold_processed_at
FROM 
    {{ ref('obt_b')}}
 
