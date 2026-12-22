select a.customer_id from {{ ref('fct_orders') }} a
left join {{ ref('dim_customer') }} b on a.customer_id = b.customer_id
where b.customer_id is null
