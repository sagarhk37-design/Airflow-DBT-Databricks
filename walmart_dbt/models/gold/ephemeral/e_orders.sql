select 
    Distinct
    order_id,
    order_item_id,
    payment_method,
    order_status,
    order_created_timestamp,
    order_updated_timestamp,
    order_timestamp,
    order_is_active,
    order_updated_at,
    obt_b_updated_at,
    current_timestamp() AS e_orders_gold_updated_at
from {{ ref('obt_b') }}
