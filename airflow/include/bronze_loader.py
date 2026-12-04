"""Load Olist CSV files from S3 into insert-only bronze tables.
Tables loaded from S3 into bronze: columns in CSV header order, and whether split by date.

The product category translation file is deliberately not listed. It is never uploaded to S3
or loaded by Airflow; it becomes a dbt seed (see the PRD, Phase 9).
"""

import io
from datetime import date



BRONZE_TABLES_DICT = {
    "customers": {
        "columns": [
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ],
        "split_by_date": False,
    },
    "geolocation": {
        "columns": [
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state",
        ],
        "split_by_date": False,
    },
    "products": {
        "columns": [
            "product_id",
            "product_category_name",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        ],
        "split_by_date": False,
    },
    "sellers": {
        "columns": [
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state",
        ],
        "split_by_date": False,
    },
    "order_items": {
        "columns": [
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value",
        ],
        "split_by_date": True,
    },
    "order_payments": {
        "columns": [
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
        ],
        "split_by_date": True,
    },
    "order_reviews": {
        "columns": [
            "review_id",
            "order_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
        ],
        "split_by_date": True,
    },
    "orders": {
        "columns": [
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ],
        "split_by_date": True,
    },
}


def ensure_table(conn, table, columns):
    """Create the bronze table and its index if missing, then commit."""
    column_sql = ", ".join(f"{name} text" for name in columns)
    with conn.cursor() as cursor:
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS bronze.{table} (
                {column_sql},
                _source_key      text        NOT NULL,
                task_instance_id uuid        NOT NULL,
                _created_at      timestamptz NOT NULL DEFAULT now()
            )
        """)
        cursor.execute(
            f"CREATE INDEX IF NOT EXISTS {table}_source_key_idx ON bronze.{table} (_source_key)"
        )
    conn.commit()


def select_new_keys(conn, s3_hook, bucket, prefix, table, split_by_date, cutoff):
    """Return the S3 keys up to the cutoff date that are not yet in bronze."""
    keys = s3_hook.list_keys(bucket_name=bucket, prefix=f"{prefix}/{table}/") or []
    keys = [k for k in keys if k.endswith(".csv")]
    if split_by_date:
        # The parent folder is named date_YYYY-MM-DD
        keys = [
            k for k in keys
            if date.fromisoformat(k.split("/")[-2].removeprefix("date_")) <= cutoff
        ]
    with conn.cursor() as cursor:
        cursor.execute(f"SELECT DISTINCT _source_key FROM bronze.{table}")
        loaded = {row[0] for row in cursor.fetchall()}
    return sorted(k for k in keys if k not in loaded)


def _copy_csv(cursor, copy_sql, content):
    """Send CSV text to COPY, whichever Postgres driver Airflow is using."""
    if hasattr(cursor, "copy_expert"):      # psycopg2
        cursor.copy_expert(copy_sql, io.StringIO(content))
    else:                                   # psycopg 3
        with cursor.copy(copy_sql) as copy:
            copy.write(content)


def load_file(conn, s3_hook, bucket, key, table, columns, task_instance_id):
    """Append one S3 file to bronze and return the row count. Does not commit."""
    column_list = ", ".join(columns)
    content = s3_hook.read_key(key=key, bucket_name=bucket)
    with conn.cursor() as cursor:
        # Staging lets us add the metadata columns that the file doesn't have
        cursor.execute(
            f"CREATE TEMP TABLE IF NOT EXISTS staging ON COMMIT DROP AS "
            f"SELECT {column_list} FROM bronze.{table} WITH NO DATA"
        )
        cursor.execute("TRUNCATE staging")
        _copy_csv(
            cursor,
            f"COPY staging ({column_list}) FROM STDIN WITH (FORMAT csv, HEADER true)",
            content,
        )
        cursor.execute(
            f"INSERT INTO bronze.{table} ({column_list}, _source_key, task_instance_id) "
            f"SELECT {column_list}, %s::text, %s::uuid FROM staging",
            (key, task_instance_id),
        )
        return cursor.rowcount