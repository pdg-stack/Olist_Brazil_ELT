"""Load raw source data into the bronze schema.

Two kinds of source are handled here:

* Olist CSV files in S3, appended to insert-only tables. S3_TABLES_DICT lists each
  table's columns (in CSV header order) and whether its files are split by date.
* The 27 state capitals, downloaded from a public municipality dataset on GitHub.
  bronze.state_capitals is created once; API_TABLES_DICT lists its columns.

Hourly weather, the third source, is handled in weather_loader.py.

The product category translation file is deliberately not listed. It is never uploaded
to S3 or loaded by Airflow; it is a dbt seed (see the PRD, Phase 9).
"""

import io
from datetime import date
import unicodedata
import pandas as pd


SCHEMA = "bronze"

S3_TABLES_DICT = {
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

API_TABLES_DICT={
    "state_capitals":{
        "columns": [
                    "state",
                    "city",
                    "city_name",
                    "latitude",
                    "longitude",
                    "timezone"
                ]
    },
}


MUNICIPALITIES_URL = (
    "https://raw.githubusercontent.com/kelvins/municipios-brasileiros/"
    "503e2f70bbf1b4b7ec0b1f68b09086ccc38fe861/csv/"
)


def ensure_table(conn, table, columns):
    """Create the bronze table and its index if missing, then commit."""
    column_sql = ", ".join(f"{name} text" for name in columns)
    with conn.cursor() as cursor:
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS {SCHEMA}.{table} (
                {column_sql},
                _source_key      text        NOT NULL,
                task_instance_id uuid        NOT NULL,
                _created_at      timestamptz NOT NULL DEFAULT now()
            )
        """)
        cursor.execute(
            f"CREATE INDEX IF NOT EXISTS {table}_source_key_idx ON {SCHEMA}.{table} (_source_key)"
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
        cursor.execute(f"SELECT DISTINCT _source_key FROM {SCHEMA}.{table}")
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
            f"SELECT {column_list} FROM {SCHEMA}.{table} WITH NO DATA"
        )
        cursor.execute("TRUNCATE staging")
        _copy_csv(
            cursor,
            f"COPY staging ({column_list}) FROM STDIN WITH (FORMAT csv, HEADER true)",
            content,
        )
        cursor.execute(
            f"INSERT INTO {SCHEMA}.{table} ({column_list}, _source_key, task_instance_id) "
            f"SELECT {column_list}, %s::text, %s::uuid FROM staging",
            (key, task_instance_id),
        )
        return cursor.rowcount


def capitals_table_exists(conn):
    """Return True if bronze.state_capitals already exists."""
    table = "state_capitals"
    with conn.cursor() as cursor:
        cursor.execute(f"""
            SELECT to_regclass('{SCHEMA}.{table}') IS NOT NULL
        """)
        return cursor.fetchone()[0]  # Returns True or False


def normalize_city(name):
    """Lowercase, strip accents and hyphens so city names match across sources."""
    text = unicodedata.normalize("NFKD", name)
    text = "".join(c for c in text if not unicodedata.combining(c))
    return text.lower().replace("-", " ").strip()


def fetch_capitals():
    """Return the 27 state capitals with coordinates, as a DataFrame sorted by state.

    Downloads the pinned public municipality and state files. Raises ValueError
    unless exactly 27 capitals are found.
    """
    municipalities = pd.read_csv(MUNICIPALITIES_URL + "municipios.csv", encoding="utf-8-sig")
    states = pd.read_csv(MUNICIPALITIES_URL + "estados.csv", encoding="utf-8-sig")
    df = municipalities.merge(states[["codigo_uf", "uf"]], on="codigo_uf", validate="many_to_one")
    
    df["city"] = df["nome"].map(normalize_city)
    df = df.rename(columns={"uf": "state", "nome": "city_name", "fuso_horario": "timezone"})
    # Column order must match API_TABLES_DICT; "capital" is only used to filter below
    municipalities = df[["state", "city", "city_name", "latitude", "longitude", "timezone", "capital"]]

    # Select only capital cities
    capitals = municipalities[municipalities["capital"] == 1].drop(columns="capital")

    if len(capitals) != 27:
        raise ValueError(f"Expected 27 capitals, found {len(capitals)}")
    
    return capitals.sort_values("state")


def create_capitals(conn, df_capitals, task_instance_id):
    """Create bronze.state_capitals, insert the capitals and return the row count.

    df_capitals columns must be in the order listed in API_TABLES_DICT. Does not
    commit, so a failed insert also rolls back the table creation and the next
    run tries again.
    """
    table = "state_capitals"
    cols = list(API_TABLES_DICT[table]["columns"])
    column_sql = ", ".join(f"{name} text" for name in cols)
    insert_columns_sql = ", ".join(cols + ["task_instance_id"])
    
    # Generate one '%s' placeholder per column
    placeholders = ", ".join(["%s"] * (len(cols) + 1))
    data = [(*row, task_instance_id) for row in df_capitals.itertuples(index=False, name=None)]

    with conn.cursor() as cursor:

        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS {SCHEMA}.{table} (
                {column_sql},
                task_instance_id uuid        NOT NULL,
                _created_at      timestamptz NOT NULL DEFAULT now()
            )
        """)
        cursor.execute(
            f"CREATE INDEX IF NOT EXISTS {table}_task_instance_id_idx ON {SCHEMA}.{table} (task_instance_id)"
        )
        cursor.executemany(f"""
            INSERT INTO {SCHEMA}.{table} ({insert_columns_sql}) 
            VALUES ({placeholders})
            """, data)
    
        return cursor.rowcount
