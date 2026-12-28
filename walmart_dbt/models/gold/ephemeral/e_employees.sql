select 
    Distinct
    employee_id,
    employee_first_name,
    employee_last_name,
    employee_email,
    job_title,
    salary,
    store_id,
    employee_created_timestamp,
    employee_updated_timestamp,
    employee_is_active, 
    employee_updated_at,
    current_timestamp() AS e_employees_gold_updated_at
from {{ ref('obt_b') }}
