# Olist Brazilian E-Commerce Dataset: Reference Brief

Nov 29, 2026 · @PD

## Source and location

The data is public on Kaggle as `olistbr/brazilian-ecommerce` and is licensed CC BY-NC-SA 4.0, so it suits a non-commercial learning pipeline but not commercial reuse.

| Item | Detail |
| --- | --- |
| Kaggle page | [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) |
| Owner | Olist (Brazilian marketplace enabler) |
| Licence | [CC BY-NC-SA 4.0](https://scripts-and-tables.github.io/daa/data/): non-commercial, share-alike, attribution required |
| Size | About 135 MB unzipped |
| Files | 9 CSVs: customers, geolocation, order items, payments, reviews, orders, products, sellers, category translation |
| CLI download | `kaggle datasets download -d olistbr/brazilian-ecommerce` (needs a Kaggle API token) |
| Companion dataset | [Marketing Funnel by Olist](https://www.kaggle.com/olistbr/marketing-funnel-olist/home), joinable on `seller_id`; optional |

Kaggle's page did not return licence or update date when fetched, so both come from secondary sources. Confirm on the Kaggle page before publishing anything.

## Dataset at a glance

The dataset covers about 100k orders placed between September 2016 and October 2018 ([source](https://github.com/noturbob/Olist-Ecommerce-Analysis)), spread across 27 Brazilian states and about 4,100 cities. Dates are real, so a replay needs a fixed offset, and weather must join on the original 2016–18 timestamp.

| Table (CSV) | Rows | Grain: one row per | Joins on |
| --- | --- | --- | --- |
| `olist_orders_dataset` | 99,441 | Order | `order_id`, `customer_id` |
| `olist_order_items_dataset` | 112,650 | Item within an order | `order_id`, `product_id`, `seller_id` |
| `olist_order_payments_dataset` | 103,886 | Payment within an order | `order_id` |
| `olist_order_reviews_dataset` | \~99k | Review | `order_id` |
| `olist_customers_dataset` | 99,441 | Order-level customer id | `customer_id` |
| `olist_products_dataset` | 32,951 | Product | `product_id` |
| `olist_sellers_dataset` | 3,095 | Seller | `seller_id` |
| `olist_geolocation_dataset` | \~1M | Zip prefix and coordinate (duplicates) | zip code prefix |
| `product_category_name_translation` | \~71 | Category | `product_category_name` |

Row counts for orders, items, payments, customers, products and sellers come from [this dataset summary](https://scripts-and-tables.github.io/daa/data/) and the [analysis repo](https://github.com/noturbob/Olist-Ecommerce-Analysis). Rows marked \~ are approximate from memory; verify after download.

## Field guide

`orders` is the hub: every other table joins to it directly or through `order_items`. Field meanings below are from the dataset's data schema, from memory; check against the CSV headers after download.

| Table | Key fields | Meaning |
| --- | --- | --- |
| `orders` | `order_id`, `customer_id` | One order. `customer_id` is unique per order, not per person |
| `orders` | `order_status` | `created`, `approved`, `invoiced`, `processing`, `shipped`, `delivered`, `canceled`, `unavailable` |
| `orders` | `order_purchase_timestamp`, `order_approved_at` | When the customer ordered and when payment was approved |
| `orders` | `order_delivered_carrier_date`, `order_delivered_customer_date` | Handover to carrier, and arrival at the customer |
| `orders` | `order_estimated_delivery_date` | Delivery date promised at purchase; compare with the actual date for lateness |
| `order_items` | `order_item_id`, `product_id`, `seller_id` | Item sequence within the order, what was bought, who sold it |
| `order_items` | `price`, `freight_value`, `shipping_limit_date` | Item price, shipping charge (both in BRL), and the seller's deadline to hand over to the carrier |
| `payments` | `payment_type`, `payment_installments`, `payment_value` | Method (card, boleto, voucher, debit), number of instalments, amount paid |
| `payments` | `payment_sequential` | Order can have several payments, for example voucher plus card |
| `reviews` | `review_score` | 1 to 5 stars |
| `reviews` | `review_creation_date`, `review_answer_timestamp` | Survey sent, and customer's reply time |
| `customers` | `customer_unique_id` | The actual person; use this for repeat-purchase analysis |
| `customers`, `sellers` | zip prefix, `city`, `state` | Location; state is a 2-letter code such as SP |
| `products` | `product_category_name`, `product_weight_g`, dimensions in cm | Category (Portuguese) and shipping size and weight |
| `geolocation` | zip prefix, `lat`, `lng` | Coordinates per zip prefix; many rows per prefix |
| `translation` | `product_category_name_english` | English name for each Portuguese category |

## Data quality quirks

The data is realistic and messy, which is useful: most cleaning belongs in silver, backed by dbt tests. These come from memory of the dataset; confirm each with a profiling query.

- **Two customer ids:** `customer_id` changes per order. Count people with `customer_unique_id`.
- **Fan-out joins:** orders have several items, payments and sometimes several reviews. Aggregate before joining to `orders` or revenue is double-counted.
- **Missing dates:** `order_delivered_customer_date` is null for undelivered orders, and a few delivered orders also lack it.
- **Impossible sequences:** test for delivery before purchase or carrier handover before approval.
- **Missing translations:** a few product categories (for example `pc_gamer`) have no row in the translation table.
- **Null categories:** some products have no category or dimensions.
- **Typos in headers:** `product_name_lenght` and `product_description_lenght` are misspelled in the source.
- **Duplicate geolocation rows:** roughly a million rows for a much smaller set of zip prefixes, so average the coordinates per prefix.

## Seed table candidates

Only one Olist file is a natural dbt seed (the category translation). The rest of the seeds are small reference tables you write yourself, which is where your business judgement shows.

| Seed | Origin | Rows | Columns | Feeds |
| --- | --- | --- | --- | --- |
| `product_category_name_translation` | Olist file | \~71 | Portuguese name, English name | `dim_product` |
| `seed_br_states` | Hand-built | 27 | State code, name, region, capital, capital lat/long, timezone | `dim_customer`, `dim_seller`, weather join |
| `seed_product_category_group` | Hand-built | \~75 | English category, parent group (Home, Electronics, Fashion, Beauty, and so on) | `dim_product` |
| `seed_order_status` | Hand-built | 8 | Status, funnel stage, `is_final`, `counts_as_revenue` | `fct_orders` |
| `seed_payment_type` | Hand-built | 5 | Type, prepaid flag, instant-settlement flag | `fct_payments` |
| `seed_review_score_bucket` | Hand-built | 5 | Score, detractor / neutral / promoter | `fct_reviews` |
| `seed_br_holidays` | Hand-built | \~30 | Date, holiday name, type (national, Carnival, Black Friday) for 2016–18 | `dim_date` |

Not seeds: sellers (3,095 rows), customers, products, geolocation and all transactional tables load into bronze as sources. Generate `dim_date` with `dbt_utils.date_spine` and join the holidays seed. Add the missing categories to your own copy of the translation seed, and let a `relationships` test prove the gap is closed.

## Weather enrichment and open items

The plan is to pull hourly 2016–18 weather for the 27 state capitals once, from the Open-Meteo Historical Weather API, and join it to orders by customer state and original timestamp. The [free tier](https://open-meteo.com/en/pricing) allows 10,000 calls a day for non-commercial use with attribution and includes this API, so about 27 calls cover the backfill. The [API reaches back to 1940](https://open-meteo.com/en/docs/historical-weather-api); the separate Historical Forecast API starts only around 2022 and is not used.

- [ ] Download the CSVs and confirm row counts, date range and licence on the Kaggle page
- [ ] Profile the quirks above and decide which become dbt tests
- [ ] Fix the replay date offset (a multiple of 7 days keeps weekday patterns)
- [ ] Draft `seed_product_category_group` and `seed_br_holidays` for review

**Sources**

- [Kaggle dataset page](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
- [Dataset summary: licence, size, row counts](https://scripts-and-tables.github.io/daa/data/)
- [Analysis repo: entity counts, date range](https://github.com/noturbob/Olist-Ecommerce-Analysis)
- [Open-Meteo pricing](https://open-meteo.com/en/pricing)
- [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)
