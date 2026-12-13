{{
    config(
        materialized = 'incremental',
        unique_key   = 'customer_id'
    )
}}

select
 customer_id,
 first_name,
 last_name,
 email,
 phone,
 city,
    province,
    country,
    created_timestamp,
    updated_timestamp,
    is_active,
    current_timestamp() as processed_at
    from 
    {{source('walmart_databricks','customers')}}
    {% if is_incremental() %}
    where updated_timestamp > (select coalesce(max(updated_timestamp), '1900-01-01') from {{ this }})
    {% endif %}