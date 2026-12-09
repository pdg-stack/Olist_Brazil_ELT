{{ config(severity='warn') }}

{#-
    Singular test: for every order, what the customer paid should be close to the
    items plus freight. Vouchers and rounding explain small gaps, so we only flag
    gaps above 1 BRL. Orders with no items or no payment are skipped.
    It is a warning because a few orders in the raw Olist data do not reconcile.
-#}
select
    order_id,
    order_total,
    payment_total,
    abs(order_total - payment_total) as gap
from {{ ref('fct_orders') }}
where items_count > 0
  and payments_count > 0
  and abs(order_total - payment_total) > 1
