-- Built from the employee table directly, not from obt_b.
-- Orders carry no employee_id, so employees cannot be joined to order lines
-- without fanning them out (one copy of each line per employee at the store).
SELECT
    employee_id,
    first_name AS employee_first_name,
    last_name AS employee_last_name,
    email AS employee_email,
    salary,
    job_title,
    store_id,
    created_timestamp AS employee_created_timestamp,
    updated_timestamp AS employee_updated_timestamp,
    is_active AS employee_is_active,
    processed_at AS employee_processed_at,
    CURRENT_TIMESTAMP() AS employee_gold_processed_at
FROM
    {{ ref('employees') }}
