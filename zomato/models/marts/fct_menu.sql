select menu_id, restaurant_id, f_id, price as menu_price from {{ ref('stg_menu') }}
