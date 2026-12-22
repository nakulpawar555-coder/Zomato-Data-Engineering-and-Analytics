select a.order_date from {{ ref('fct_orders') }} a
left join {{ ref('dim_date') }} b on a.order_date = b.date_day
where b.date_day is null
