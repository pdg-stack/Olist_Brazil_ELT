"""Stage the Olist dataset in S3: download from Kaggle, split by day, upload.

Inputs: settings from the root .env file (see docs/aws_s3_setup.md).
Outputs: CSVs in data/raw and data/processed, and objects in the S3 bucket.

Example:
    uv run python scripts/stage_data_s3.py process upload
"""

import argparse
from pathlib import Path
import os
import shutil
import pandas as pd
import unicodedata
import kagglehub
from dotenv import load_dotenv

import boto3
from boto3.exceptions import S3UploadFailedError

load_dotenv()  # Reads .env into os.environ

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
SEED_DIR = PROJECT_ROOT / "data" / "seed"

MUNICIPALITIES_URL = (
    "https://raw.githubusercontent.com/kelvins/municipios-brasileiros/"
    "503e2f70bbf1b4b7ec0b1f68b09086ccc38fe861/csv/"
)


# Olist Brazil Data Source: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce/data
def download_olist_data():
    """Download the Olist dataset from Kaggle into data/raw.

    Inputs: KAGGLE_API_TOKEN from the environment; data/raw must exist.
    Outputs: the dataset CSVs in data/raw; prints the row count of each CSV there.
    """

    files = sorted([f for f in os.listdir(RAW_DIR) if f.endswith(".csv")])
    print(f"{len(files)} csv files already exist in the raw data folder: {RAW_DIR}")

    # Download all the files from the Kaggle dataset and extract them to the raw data folder
    path = kagglehub.dataset_download("olistbr/brazilian-ecommerce", output_dir=RAW_DIR, force_download=False)
    # Get all CSV files in the folder (sorted alphabetically)
    files = sorted([f for f in os.listdir(path) if f.endswith(".csv")])

    print(f"{len(files)} csv files downloaded and extracted here:", path)

    for file in files:
        file_path = os.path.join(path, file)
        df = pd.read_csv(file_path)
        print(f"{file}: {len(df):,} rows")



# Raw file name -> table name, for tables that are not split by date
STATIC_TABLES = {
    "olist_customers_dataset.csv": "customers",
    "olist_geolocation_dataset.csv": "geolocation",
    "olist_products_dataset.csv": "products",
    "olist_sellers_dataset.csv": "sellers",
    "product_category_name_translation.csv": "product_category_name_translation",
}

# These tables get split by date and moved to /data/processed and then S3
DYNAMIC_TABLES = {
"olist_order_items_dataset.csv": 'order_items',
"olist_order_payments_dataset.csv": 'order_payments',
"olist_order_reviews_dataset.csv":'order_reviews',
"olist_orders_dataset.csv": 'orders',
}

def read_raw(file_name):
    """Read one raw CSV with every value kept as the original text."""
    # keep_default_na=False stops text such as "NA" or "null" being blanked
    return pd.read_csv(RAW_DIR / file_name, dtype=str, keep_default_na=False)


def write_daily_splits(df, table, date_col, drop_date_col=False):
    """Write one CSV per day to processed/<table>/date_YYYY-MM-DD/<table>.csv."""
    # The first 10 characters of "YYYY-MM-DD HH:MM:SS" are the date
    days = df[date_col].str[:10]

    # groupby would silently skip missing keys, so stop loudly instead
    missing = (days.isna() | days.eq("")).sum()
    if missing:
        raise ValueError(f"{table}: {missing} rows have no partition date")

    rows_written = 0
    file_count = 0
    for day, group in df.groupby(days):
        out_dir = PROCESSED_DIR / table / f"date_{day}"
        out_dir.mkdir(parents=True, exist_ok=True)
        # Remove the date column only when we borrowed it from another table
        output = group.drop(columns=date_col) if drop_date_col else group
        output.to_csv(out_dir / f"{table}.csv", index=False)
        rows_written += len(output)
        file_count += 1

    if rows_written != len(df):
        raise ValueError(f"{table}: wrote {rows_written:,} of {len(df):,} rows")
    print(f"{table}: {rows_written:,} rows into {file_count} daily files")


def copy_static_tables():
    """Copy the date-independent tables unchanged to processed/<table>/."""
    for file_name, table in STATIC_TABLES.items():
        out_dir = PROCESSED_DIR / table
        out_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(RAW_DIR / file_name, out_dir / f"{table}.csv")
        print(f"{table}: copied")


def write_top_cities(municipalities, top_n=245):
    """Write the top_n cities by order count to data/seed/seed_top_cities.csv."""
    orders = read_raw("olist_orders_dataset.csv")
    customers = read_raw("olist_customers_dataset.csv")
    merged = orders.merge(customers, on="customer_id", how="left", validate="many_to_one")
    merged["city"] = merged["customer_city"].map(normalize_city)

    # Count by state AND city, because city names repeat across states
    counts = merged.value_counts(["customer_state", "city"]).reset_index(name="order_count")
    counts = counts.rename(columns={"customer_state": "state"})
    counts["order_share_pct"] = (counts["order_count"] / len(merged) * 100).round(3)

    top = counts.head(top_n).merge(
        municipalities.drop(columns="capital"),
        on=["state", "city"], how="left", validate="one_to_one",
    )
    unmatched = top[top["latitude"].isna()]
    if not unmatched.empty:
        raise ValueError(f"No coordinates for: {unmatched[['state', 'city']].values.tolist()}")
    top.to_csv(SEED_DIR / "top_order_cities.csv", index=False)
    print(f"top_order_cities: {len(top)} rows, {top['order_count'].sum() / len(merged):.2%} of orders")



def normalize_city(name):
    """Lowercase, strip accents and hyphens so city names match across sources."""
    text = unicodedata.normalize("NFKD", name)
    text = "".join(c for c in text if not unicodedata.combining(c))
    return text.lower().replace("-", " ").strip()


def read_municipalities():
    """Return every Brazilian municipality with state, coordinates and capital flag."""
    municipalities = pd.read_csv(MUNICIPALITIES_URL + "municipios.csv", encoding="utf-8-sig")
    states = pd.read_csv(MUNICIPALITIES_URL + "estados.csv", encoding="utf-8-sig")
    df = municipalities.merge(states[["codigo_uf", "uf"]], on="codigo_uf", validate="many_to_one")
    df["city"] = df["nome"].map(normalize_city)
    df = df.rename(columns={"uf": "state", "nome": "city_name"})
    return df[["state", "city", "city_name", "latitude", "longitude", "capital"]]


def write_state_capitals(municipalities):
    """Write the 27 state capitals to data/seed/seed_state_capitals.csv."""
    capitals = municipalities[municipalities["capital"] == 1].drop(columns="capital")
    if len(capitals) != 27:
        raise ValueError(f"Expected 27 capitals, found {len(capitals)}")
    capitals.sort_values("state").to_csv(SEED_DIR / "state_capitals.csv", index=False)
    print(f"state_capitals: {len(capitals)} rows")


def process_olist_data():
    """Split the transactional tables by day and copy the static ones."""
    orders = read_raw("olist_orders_dataset.csv")
    write_daily_splits(orders, "orders", "order_purchase_timestamp")

    reviews = read_raw("olist_order_reviews_dataset.csv")
    write_daily_splits(reviews, "order_reviews", "review_creation_date")

    # Items and payments have no purchase date, so borrow it from orders
    order_dates = orders[["order_id", "order_purchase_timestamp"]].rename(
        columns={"order_purchase_timestamp": "partition_date"}
    )
    for table in ("order_items", "order_payments"):
        df = read_raw(f"olist_{table}_dataset.csv").merge(
            order_dates, on="order_id", how="left", validate="many_to_one"
        )
        write_daily_splits(df, table, "partition_date", drop_date_col=True)

    copy_static_tables()

    # Determine top cities and capital cities for which we will fetch the Weather data in Airflow ETL
    municipalities = read_municipalities()
    write_top_cities(municipalities)
    write_state_capitals(municipalities)


def upload_to_s3():
    """Upload every CSV under data/processed to S3, keeping the folder layout.

    Inputs: AWS_S3_UPLOADER_ACCESS_KEY_ID, AWS_S3_UPLOADER_SECRET_ACCESS_KEY,
    S3_BUCKET_REGION, S3_BUCKET_NAME and S3_PREFIX from the environment.
    Outputs: one object per file at <S3_PREFIX>/<path under data/processed>.
    Stops with an error message at the first failed upload.
    """

    s3_client = boto3.client(
        "s3",
        aws_access_key_id=os.getenv("AWS_S3_UPLOADER_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_S3_UPLOADER_SECRET_ACCESS_KEY"),
        region_name=os.getenv("S3_BUCKET_REGION"),
    )

    s3_bucket_name = os.getenv("S3_BUCKET_NAME")
    s3_prefix = os.getenv("S3_PREFIX")  # Optional base folder in S3
    
    # Loop over all the structure in the processed directory and upload each file to S3
    for file_path in PROCESSED_DIR.rglob("*.csv"):
        if file_path.is_file():

            # Retain the folder hierarchy in S3 under {s3_prefix} folder
            s3_object_key = f"{s3_prefix}/{file_path.relative_to(PROCESSED_DIR).as_posix()}"  # Use forward slashes for S3 keys

            try:
                s3_client.upload_file(
                    Filename=str(file_path),
                    Bucket=s3_bucket_name,
                    Key=s3_object_key,
                    ExtraArgs={'ContentType': 'text/csv'}
                )
                print(f"Uploaded {file_path} to s3://{s3_bucket_name}/{s3_object_key}")
            
            except S3UploadFailedError as e:
                raise SystemExit(f"Upload failed for {file_path}: {e}")



if __name__ == "__main__":

    
    # Create raw, processed, seed folders under /data/ if they don't exist
    os.makedirs(RAW_DIR, exist_ok=True)
    os.makedirs(PROCESSED_DIR, exist_ok=True)
    os.makedirs(SEED_DIR, exist_ok=True)

    # Parse the args and run selected stages if desired
    parser = argparse.ArgumentParser(description="Run selected stages.")
    parser.add_argument(
        "stages",
        nargs="*",
        choices=("download", "process", "upload"),
        help="Stages to run (default: all stages with a defined function).",
    )
    args = parser.parse_args()

    stage_functions = {
        "download": globals().get("download_olist_data"),
        "process": globals().get("process_olist_data"),
        "upload": globals().get("upload_to_s3"),
    }
    selected_stages = args.stages or list(stage_functions)

    for stage_name in selected_stages:
        stage_function = stage_functions[stage_name]
        if callable(stage_function):
            stage_function()
        else:
            print(f"Skipping '{stage_name}': its function is not defined.")


