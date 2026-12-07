{#- One row per review. Joined to the order so score can be compared with lateness. -#}
select
    r.review_id,
    r.order_id,
    r.review_score,
    b.score_bucket,
    r.review_comment_message is not null as has_comment,
    r.review_creation_date,
    r.review_answer_timestamp,
    round((extract(epoch from r.review_answer_timestamp - r.review_creation_date) / 3600)::numeric, 1) as answer_lag_hours,
    o.purchase_date,
    o.customer_state,
    o.is_delivery_observed,
    o.is_late
from {{ ref('order_reviews') }} as r
inner join {{ ref('fct_orders') }} as o on o.order_id = r.order_id
left join {{ ref('review_score_bucket') }} as b on b.review_score = r.review_score
