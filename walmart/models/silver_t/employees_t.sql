{{
    config(
        materialized = 'incremental',
        unique_key   = 'employee_id'
    )
}}

select
 employee_id,
 store_id,
 first_name,
 last_name,
    email,
    job_title,
    salary,
    created_timestamp,
    updated_timestamp,
    is_active,
    current_timestamp() as processed_at
    from 
    {{source('walmart_databricks','employees')}}
    
    {% if is_incremental() %}
    where updated_timestamp > (select coalesce(max(updated_timestamp), '1900-01-01') from {{ this }})
    {% endif %}