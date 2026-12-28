select 
    Distinct
    product_id,
    product_name,
    category,
    brand,
    price,
    product_created_timestamp,
    product_updated_timestamp,
    product_is_active,
    product_updated_at,
    current_timestamp() AS e_products_gold_updated_at
from {{ ref('obt_b') }}
