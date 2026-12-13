{{
    config(
        materialized = 'incremental',
        unique_key   = 'order_id'
    )
}}

select
 order_id,
 customer_id,
 store_id,
 order_timestamp,
 payment_method,
    order_status,
    total_amount,
    created_timestamp,
    updated_timestamp,
    is_active,
    current_timestamp() as processed_at
    from 
    {{source('walmart_databricks','orders')}}
   
    {% if is_incremental() %}
    where updated_timestamp > (select coalesce(max(updated_timestamp), '1900-01-01') from {{ this }})
    {% endif %}