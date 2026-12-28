select  
    order_id,
    order_item_id,
    product_id,
    employee_id,
    store_id,
    customer_id,
    quantity,
    unit_price, 
    total_amount,
    line_amount
from {{ ref('obt_b') }}