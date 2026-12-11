# AWS S3 setup

Complete these steps before running the part of the pipeline that stages data in S3. You will end up with:

- a private S3 bucket
- an **uploader** IAM user, used by the script on your laptop (can list the bucket and write objects)
- a **reader** IAM user, used by Airflow (can list the bucket and read objects)
- the settings in your local `.env` files

## Before you start

- An AWS account.
- AWS may charge for storage and requests. Check current S3 pricing and set up the budget alert in step 1.
- Choose **one AWS region** and use it everywhere.

Replace these placeholders wherever they appear:

| Placeholder | Meaning | Example |
|---|---|---|
| `YOUR_BUCKET` | Your bucket name | `yourname-olist-data` |
| `YOUR_REGION` | Your region code | `ap-south-1` |

## 1. Secure the account

1. Sign in as the root user and enable **MFA** (top-right account menu > **Security credentials**).
2. Go to **Billing and Cost Management > Budgets > Create budget**. Choose the zero-spend template or a small monthly cost budget, and add your email for alerts.
3. Do **not** create access keys for the root user.

## 2. Create a private bucket

Go to **S3 > Create bucket** and set:

| Setting | Value |
|---|---|
| AWS Region | `YOUR_REGION` |
| Bucket name | `YOUR_BUCKET` (globally unique; lowercase letters, numbers and hyphens; no underscores) |
| Object Ownership | ACLs disabled |
| Block Public Access | **Block all public access** ticked |
| Bucket Versioning | Disabled |
| Default encryption | SSE-S3 |

## 3. Create the IAM policies

Go to **IAM > Policies > Create policy**, open the **JSON** tab and paste the policy. Create two.

### `olist_s3_uploader`

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::YOUR_BUCKET"
    },
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:AbortMultipartUpload"],
      "Resource": "arn:aws:s3:::YOUR_BUCKET/*"
    }
  ]
}
```

### `olist_s3_reader`

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::YOUR_BUCKET"
    },
    {
      "Effect": "Allow",
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::YOUR_BUCKET/*"
    }
  ]
}
```

`s3:ListBucket` applies to the bucket itself. Object actions apply to `YOUR_BUCKET/*`.

## 4. Create the IAM users

Go to **IAM > Users > Create user**.

| User | Attach policy |
|---|---|
| `olist_uploader` | `olist_s3_uploader` |
| `olist_reader` | `olist_s3_reader` |

For both users, leave **console access unticked** and choose **Attach policies directly**.

## 5. Create access keys

For each user, open **Security credentials > Create access key** and choose **Command Line Interface (CLI)**.

The secret access key is shown **only once**. Save both key pairs in a password manager.

## 6. Check the permissions (optional)

No local tools are needed. Open the [IAM Policy Simulator](https://policysim.aws.amazon.com/), select a user, choose the **Amazon S3** action, enter the resource ARN and run the simulation.

| User | Action | Resource | Expected |
|---|---|---|---|
| `olist_uploader` | `ListBucket` | `arn:aws:s3:::YOUR_BUCKET` | Allowed |
| `olist_uploader` | `PutObject` | `arn:aws:s3:::YOUR_BUCKET/test.csv` | Allowed |
| `olist_uploader` | `GetObject` | `arn:aws:s3:::YOUR_BUCKET/test.csv` | Denied |
| `olist_reader` | `ListBucket` | `arn:aws:s3:::YOUR_BUCKET` | Allowed |
| `olist_reader` | `GetObject` | `arn:aws:s3:::YOUR_BUCKET/test.csv` | Allowed |
| `olist_reader` | `PutObject` | `arn:aws:s3:::YOUR_BUCKET/test.csv` | Denied |

## 7. Configure the project

All settings live in `.env` files inside the project. No AWS CLI or profile setup is required.

### Root `.env` (upload script)

Copy `.env.example` to `.env` if you have not already, then set:

| Variable | Value |
|---|---|
| `KAGGLE_API_TOKEN` | Your Kaggle API token, used to download the dataset |
| `AWS_S3_UPLOADER_ACCESS_KEY_ID` | **Uploader** access key ID |
| `AWS_S3_UPLOADER_SECRET_ACCESS_KEY` | **Uploader** secret access key |
| `S3_BUCKET_REGION` | `YOUR_REGION` |
| `S3_BUCKET_NAME` | `YOUR_BUCKET` |
| `S3_PREFIX` | Folder inside the bucket to upload under, for example `daily_uploads`. Do not leave it empty or add a trailing `/` |

### `airflow/.env` (reading from S3)

Add the **reader** keys as an Airflow connection with the ID `aws_s3`, on a single line, without `export`:

```text
AIRFLOW_CONN_AWS_S3={"conn_type":"aws","login":"READER_ACCESS_KEY_ID","password":"READER_SECRET_ACCESS_KEY","extra":{"region_name":"YOUR_REGION"}}
```

If Airflow is already running, restart it from the `airflow` folder with `astro dev restart`. Connections defined this way do not appear in the Airflow UI.

## 8. Stage the data

From the project root, install the dependencies and run the stages one at a time:

```powershell
uv sync
uv run python scripts/stage_data_s3.py download
uv run python scripts/stage_data_s3.py process
uv run python scripts/stage_data_s3.py upload
```

Running the script without a stage name runs all three.

`process` writes these files to `data/processed/`:

| Tables | Path | Split by |
|---|---|---|
| `orders` | `orders/date_YYYY-MM-DD/orders.csv` | Order purchase date |
| `order_items`, `order_payments` | `<table>/date_YYYY-MM-DD/<table>.csv` | Order purchase date |
| `order_reviews` | `order_reviews/date_YYYY-MM-DD/order_reviews.csv` | Review creation date |
| `customers`, `geolocation`, `products`, `sellers` | `<table>/<table>.csv` | Not split |

`product_category_name_translation.csv` is deliberately not staged or uploaded. It stays in `data/raw/` and is copied by hand into the dbt seeds folder after `dbt init`.

Expected row counts for the split tables:

| Table | Rows |
|---|---|
| `orders` | 99,441 |
| `order_reviews` | 99,224 |
| `order_items` | 112,650 |
| `order_payments` | 103,886 |

`upload` sends every CSV under `data/processed/` to `s3://YOUR_BUCKET/<S3_PREFIX>/`, keeping the same layout. It uploads about 2,500 files one at a time, so allow several minutes. Afterwards, check a few objects in the S3 console.

## 9. Optional: add a changed sellers file (to test snapshots)

The Olist sellers never change, so the SCD type 2 snapshot on `dim_seller` would never show a second version. `scripts/change_seller_in_s3.py` fixes that by adding **one extra file** to the sellers folder:

```
s3://YOUR_BUCKET/<S3_PREFIX>/sellers/sellers.csv                       original, loaded once
s3://YOUR_BUCKET/<S3_PREFIX>/sellers/sellers_change_<UTC timestamp>.csv   one row: a seller with a new city
```

It is a separate, new file because the bronze loader remembers every S3 file it has loaded and skips it afterwards, so editing `sellers.csv` in place would never be picked up. The new file holds the same four columns as `sellers.csv`, with one seller's `seller_city` replaced.

```powershell
uv run python scripts/change_seller_in_s3.py --dry-run    # preview, uploads nothing
uv run python scripts/change_seller_in_s3.py              # upload the file
```

Options: `--seller-id <id>` picks the seller (default: the first in the file) and `--new-city <name>` sets the city (default: `curitiba`). The script uses the same uploader keys as `stage_data_s3.py`, so no extra setup is needed.

What happens next: the next ingestion run loads the file into `bronze.sellers` as a newer row for the same `seller_id`. Silver then updates that seller (`_updated_at` moves), and `dim_seller_snapshot` keeps both versions.

Things to know:
- **Optional and test-only.** The pipeline works without it. Skip it if you do not want fake history.
- **Shared by every environment.** All environments read the same bucket, so dev, staging and prod each load the change the first time they ingest after the upload.
- **Row counts.** After it is loaded, `bronze.sellers` has one more row than `sellers.csv` (3,095 + 1). Silver still has one row per seller.
- **Removing the file from S3 does not undo it.** Bronze is insert-only, so a row that was already loaded stays.
- **Do not re-run `upload` expecting to remove it.** `upload` only adds files; it never deletes.
- Each run of the script creates a new file with a new timestamp, so running it twice with different cities creates a third version.

## Security rules

- Never commit `.env` files or access keys. Only variable names go in `.env.example`.
- Never use root access keys.
- Keep the bucket private.
- If a key is exposed, deactivate and delete it in IAM, then create a new one.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `AccessDenied` where success is expected | Wrong user's keys, or the bucket name in the policy does not match |
| `InvalidAccessKeyId` or `SignatureDoesNotMatch` | Key copied incorrectly, or extra spaces in `.env` |
| `NoSuchBucket` | Typo in the bucket name |
| Region or redirect errors | The configured region differs from the bucket's region |
| `Unable to locate credentials` | The key variables are empty or misspelled in the root `.env` |
| Object keys start with `None/` | `S3_PREFIX` is missing from the root `.env` |

## Cleanup

When you no longer need the project: empty and delete the bucket, then delete both IAM users and both policies.
