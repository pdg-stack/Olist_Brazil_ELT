"""Simulate a seller moving to another city, to create history for the SCD type 2 snapshots.

Why a new file: the bronze loader remembers every S3 file it has loaded and skips it
next time, so editing sellers.csv in place would never be picked up. Instead this
uploads a NEW file to the sellers/ folder holding just the changed row. The next
ingestion run loads it as a newer row for the same seller_id; silver then updates
that seller (its _updated_at moves) and the dim_seller snapshot keeps both versions.

Inputs:  data/processed/sellers/sellers.csv (made by stage_data_s3.py process);
         AWS_S3_UPLOADER_ACCESS_KEY_ID, AWS_S3_UPLOADER_SECRET_ACCESS_KEY,
         S3_BUCKET_REGION, S3_BUCKET_NAME and S3_PREFIX from the root .env file.
Outputs: one object, <S3_PREFIX>/sellers/sellers_change_<UTC timestamp>.csv.

Example:
    uv run python scripts/change_seller_in_s3.py --dry-run
    uv run python scripts/change_seller_in_s3.py --seller-id <id> --new-city curitiba
"""

import argparse
import os
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pandas as pd
from dotenv import load_dotenv

load_dotenv()  # Reads .env into os.environ

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SELLERS_FILE = PROJECT_ROOT / "data" / "processed" / "sellers" / "sellers.csv"


def build_changed_row(seller_id, new_city):
    """Return a one-row DataFrame: the seller from sellers.csv with its city replaced.

    Inputs: seller_id to change (None = the first seller in the file) and the new city.
    Outputs: a DataFrame with the same columns as sellers.csv, as text.
    Raises ValueError if the seller is not found or already has that city.
    """
    # dtype=str keeps zip codes such as "04482" intact
    sellers = pd.read_csv(SELLERS_FILE, dtype=str, keep_default_na=False)

    if seller_id is None:
        seller_id = sellers["seller_id"].iloc[0]
    row = sellers[sellers["seller_id"] == seller_id].copy()
    if row.empty:
        raise ValueError(f"seller_id {seller_id} is not in {SELLERS_FILE}")

    old_city = row["seller_city"].iloc[0]
    # Compare the way silver cleans the value, so we never upload a "change" that is not one
    if old_city.strip().lower() == new_city.strip().lower():
        raise ValueError(f"Seller {seller_id} is already in '{old_city}'; pick another city")

    row["seller_city"] = new_city
    print(f"Seller {seller_id}: '{old_city}' -> '{new_city}'")
    return row


def upload_row(row):
    """Upload the one-row CSV to S3 under a unique, timestamped file name."""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    key = f"{os.environ['S3_PREFIX']}/sellers/sellers_change_{stamp}.csv"

    s3_client = boto3.client(
        "s3",
        aws_access_key_id=os.environ["AWS_S3_UPLOADER_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_S3_UPLOADER_SECRET_ACCESS_KEY"],
        region_name=os.environ["S3_BUCKET_REGION"],
    )
    s3_client.put_object(
        Bucket=os.environ["S3_BUCKET_NAME"],
        Key=key,
        Body=row.to_csv(index=False).encode("utf-8"),
        ContentType="text/csv",
    )
    print(f"Uploaded s3://{os.environ['S3_BUCKET_NAME']}/{key}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Change one seller's city in S3.")
    parser.add_argument("--seller-id", help="Seller to change (default: first in the file)")
    parser.add_argument("--new-city", default="curitiba", help="City to move the seller to")
    parser.add_argument("--dry-run", action="store_true", help="Show the change without uploading")
    args = parser.parse_args()

    changed_row = build_changed_row(args.seller_id, args.new_city)
    if args.dry_run:
        print("Dry run, nothing uploaded. File content would be:")
        print(changed_row.to_csv(index=False))
    else:
        upload_row(changed_row)
