select review_id, order_id, customer_id, restaurant_id, rating, review_date
from {{ ref('stg_reviews') }}
