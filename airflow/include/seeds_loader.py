
"""Build the lookup tables that Airflow writes into the seeds schema.

seeds.top_order_cities is rebuilt on every run from the orders in bronze.
seeds.state_capitals is created once from a public municipality dataset.
"""

import unicodedata
import pandas as pd

SEED_TABLES_DICT={
    "top_order_cities": {
        "columns": [
            "state",
            "city",
            "order_count",
            "order_share_pct",
        ]
    },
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

def ensure_top_cities_table(conn):
    """Create seeds.top_order_cities and its index if missing, then commit."""
    table = "top_order_cities"
    with conn.cursor() as cursor:
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS seeds.{table} (
                state               text        NOT NULL,
                city                text        NOT NULL,
                order_count         bigint      NOT NULL,
                order_share_pct     numeric     NOT NULL,
                task_instance_id    uuid        NOT NULL,
                _created_at      timestamptz NOT NULL DEFAULT now()
            )
        """)
        cursor.execute(
            f"CREATE INDEX IF NOT EXISTS {table}_task_instance_id_idx ON seeds.{table} (task_instance_id)"
        )
    conn.commit()
    

def rebuild_top_cities(conn, task_instance_id):
    """Replace all rows with the cities that make up the top 75% of orders.

    Cities are ranked by order count, with ties settled by state and city name.
    Returns (rows_inserted, rows_deleted). Does not commit, so the delete and
    the insert succeed or fail together in the caller's transaction.
    """
    table = "top_order_cities"
    changed_count = {}
    
    with conn.cursor() as cursor:

        # Just remove all the rows
        cursor.execute(f"""
            DELETE FROM seeds.{table}
        """)

        changed_count["deleted"] = cursor.rowcount

        # Insert rows based on top 75%ile of cities by order volume
        cursor.execute(f"""

                            INSERT INTO seeds.{table} (
                            state,
                            city,
                            order_count,
                            order_share_pct,
                            task_instance_id
                        )
                        select state, city, order_count, ROUND(order_count::numeric  / grand_total * 100, 2) as order_share_pct, %s::uuid
                        from 
                        (
                        select *,
                        SUM(order_count) OVER (ORDER BY order_count DESC, state, city) AS running_total,
                        SUM(order_count) OVER () AS grand_total
                        from 
                        (SELECT c.customer_state as state , c.customer_city as city, count(o.order_id) as order_count
                        FROM bronze.orders as o
                        LEFT JOIN bronze.customers as c ON o.customer_id = c.customer_id
                        group by 1,2
                        order by 3 desc
                        ))
                        where running_total - order_count < 0.75 * grand_total
                    """, (task_instance_id,))

        changed_count["inserted"] = cursor.rowcount
        return changed_count["inserted"], changed_count["deleted"]


def capitals_table_exists(conn):
    """Return True if seeds.state_capitals already exists."""
    table = "state_capitals"
    with conn.cursor() as cursor:
        cursor.execute(f"""
            SELECT to_regclass('seeds.{table}') IS NOT NULL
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
    # Column order must match SEED_TABLES_DICT; "capital" is only used to filter below
    municipalities = df[["state", "city", "city_name", "latitude", "longitude", "timezone", "capital"]]

    # Select only capital cities
    capitals = municipalities[municipalities["capital"] == 1].drop(columns="capital")

    if len(capitals) != 27:
        raise ValueError(f"Expected 27 capitals, found {len(capitals)}")
    
    return capitals.sort_values("state")


def create_capitals(conn, df_capitals, task_instance_id):
    """Create seeds.state_capitals, insert the capitals and return the row count.

    df_capitals columns must be in the order listed in SEED_TABLES_DICT. Does not
    commit, so a failed insert also rolls back the table creation and the next
    run tries again.
    """
    table = "state_capitals"
    cols = list(SEED_TABLES_DICT[table]["columns"])
    column_sql = ", ".join(f"{name} text" for name in cols)
    insert_columns_sql = ", ".join(cols + ["task_instance_id"])
    
    # Generate one '%s' placeholder per column
    placeholders = ", ".join(["%s"] * (len(cols) + 1))
    data = [(*row, task_instance_id) for row in df_capitals.itertuples(index=False, name=None)]

    with conn.cursor() as cursor:

        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS seeds.{table} (
                {column_sql},
                task_instance_id uuid        NOT NULL,
                _created_at      timestamptz NOT NULL DEFAULT now()
            )
        """)
        cursor.execute(
            f"CREATE INDEX IF NOT EXISTS {table}_task_instance_id_idx ON seeds.{table} (task_instance_id)"
        )
        cursor.executemany(f"""
            INSERT INTO seeds.{table} ({insert_columns_sql}) 
            VALUES ({placeholders})
            """, data)
    
        return cursor.rowcount
