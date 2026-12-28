select 
    Distinct
    customer_id,
    customer_first_name, 
    customer_last_name,
    customer_email,
    customer_phone,
    customer_city,
    customer_province,
    customer_country,
    customer_created_timestamp,
    customer_updated_timestamp,
    customer_is_active,
    customer_updated_at,
    current_timestamp() AS e_customers_gold_updated_at
from {{ ref('obt_b') }}
