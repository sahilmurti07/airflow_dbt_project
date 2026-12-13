{{
    config(
        materialized = 'incremental',
        unique_key   = 'order_item_id'
    )
}}

select
order_item_id,
order_id,
product_id,
quantity,
unit_price,
line_amount,
created_timestamp,
updated_timestamp,
is_active,
    current_timestamp() as processed_at
    from 
    {{source('walmart_databricks','orders_items')}}
   
    {% if is_incremental() %}
    where updated_timestamp > (select coalesce(max(updated_timestamp), '1900-01-01') from {{ this }})
    {% endif %}