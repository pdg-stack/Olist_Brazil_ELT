{{ config(unique_key=['review_id', 'order_id']) }}
{#-
    One row per (review_id, order_id). review_id alone is NOT unique in Olist:
    the same review id is attached to several orders, so both columns form the key.
-#}
with latest as (
    {{ dedup_latest(source('bronze', 'order_reviews'), ['review_id', 'order_id']) }}
)

select
    review_id,
    order_id,
    {{ cast_nullable('review_score', 'integer') }},
    {{ cast_nullable('review_comment_title', 'text') }},
    {{ cast_nullable('review_comment_message', 'text') }},
    {{ cast_nullable('review_creation_date', 'timestamp') }},
    {{ cast_nullable('review_answer_timestamp', 'timestamp') }},
    {{ watermark_columns() }}
from latest
