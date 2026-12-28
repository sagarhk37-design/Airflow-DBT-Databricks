select 
    Distinct
    store_id,
    store_name,
    store_city,
    store_province,
    store_country,
    store_created_timestamp,
    store_updated_timestamp,
    store_is_active,
    store_updated_at,
    current_timestamp() AS e_stores_gold_updated_at
from {{ ref('obt_b') }}
