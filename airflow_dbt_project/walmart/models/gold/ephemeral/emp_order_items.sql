select 
distinct
order_item_id,
order_item_created_timestamp,
order_item_updated_timestamp,
order_item_active,
order_item_processed_at,
current_timestamp() as order_item_gold_processed_at


from {{ref("obt_b")}}