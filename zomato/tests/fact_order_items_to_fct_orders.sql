select a.order_id from {{ ref('fact_order_items') }} a
left join {{ ref('fct_orders') }} b on a.order_id = b.order_id
where b.order_id is null
