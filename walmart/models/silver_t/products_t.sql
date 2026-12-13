{{
    config(
        materialized = 'incremental',
        unique_key   = 'product_id'
    )
}}

select
 product_id,
 product_name,
 category,
    brand,
    price,
    created_timestamp,
    updated_timestamp,
    is_active,
    current_timestamp() as processed_at
    from 
    {{source('walmart_databricks','products')}}
   
    {% if is_incremental() %}
    where updated_timestamp > (select coalesce(max(updated_timestamp), '1900-01-01') from {{ this }})
    {% endif %}