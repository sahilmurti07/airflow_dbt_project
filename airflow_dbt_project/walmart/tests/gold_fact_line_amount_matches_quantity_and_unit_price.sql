select
    order_item_id,
    quantity,
    unit_price,
    line_amount
from {{ ref('fact_orders') }}
where round(line_amount, 2) <> round(quantity * unit_price, 2)
