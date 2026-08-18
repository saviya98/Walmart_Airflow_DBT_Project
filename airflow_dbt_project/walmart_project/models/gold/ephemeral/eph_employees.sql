{{ config(
    materialized='ephemeral'
) }}

SELECT
    DISTINCT
    employee_id,
    employee_first_name,
    employee_last_name,
    employee_email,
    job_title,
    salary,
    employee_is_active,
    employee_created_timestamp,
    employee_updated_timestamp,
    employee_processed_at,
    store_id,
    current_timestamp() AS employees_gold_processed_at
FROM 
    {{ ref('obt_b')}}
 
