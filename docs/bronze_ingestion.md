# Bronze ingestion

How data gets into the `bronze` schema. The code is in `airflow/dags/ingest_olist_bronze.py` (the DAG), `airflow/include/bronze_loader.py` (S3 files and state capitals) and `airflow/include/weather_loader.py` (weather). The reasoning behind the design is in [ADR 0003](adr/0003-s3-daily-files-and-insert-only-bronze.md) and [ADR 0005](adr/0005-weather-for-state-capitals.md).

## The rules

- **Insert-only.** Bronze rows are never updated or deleted. A corrected value arrives as a new row; silver keeps the latest.
- **Raw text.** Every source column is stored as `text`, exactly as received. Typing happens in silver.
- **Load metadata** on every row: `_source_key` (the S3 key, or the weather request), `task_instance_id` (the Airflow task run that loaded it) and `_created_at` (when it was loaded).
- **Re-runs are safe.** Files already loaded are skipped, and weather continues after the latest stored hour, so running a load twice adds nothing.
- **The simulated clock limits what is loaded.** Only files and weather up to the cutoff date (run date minus 3,290 days) are loaded.

## The DAG

`ingest_olist_bronze` has three kinds of task. Its parameters are `environment` (which database to load) and an optional `run_date`.

```text
load_s3_table (one task per table, in parallel)  ──>  generate_state_capitals  ──>  load_hourly_weather
```

### 1. `load_s3_table`: Olist files from S3

One mapped task per table, driven by `S3_TABLES_DICT` in `bronze_loader.py`, which lists each table's columns (in CSV header order) and whether its files are split by date:

| Tables | Files in S3 |
|---|---|
| `orders`, `order_items`, `order_payments`, `order_reviews` | One file per day: `daily_uploads/<table>/date_YYYY-MM-DD/<table>.csv` |
| `customers`, `geolocation`, `products`, `sellers` | One file: `daily_uploads/<table>/<table>.csv` (plus any extra files, such as the optional `sellers_change_*.csv`) |

For each table the task:

1. Creates `bronze.<table>` if it does not exist (all columns `text`, plus the metadata columns and an index on `_source_key`).
2. Lists the table's CSV files in S3 and keeps those dated up to the cutoff.
3. Removes the keys that already appear in `_source_key`. What is left is the new files.
4. Loads each new file: it is read from S3, copied into a temporary staging table with `COPY`, and inserted into bronze with the metadata added.
5. Commits once at the end. If any file fails, that table's load for the run is rolled back and marked failed, and the next run tries again.

### 2. `generate_state_capitals`

Creates `bronze.state_capitals` the first time and is **skipped** afterwards (the capitals never change). It downloads the pinned municipalities and states files from GitHub, keeps the 27 capitals, normalises city names (lower case, no accents) and stores state, city, coordinates and time zone. It raises an error unless exactly 27 capitals are found.

### 3. `load_hourly_weather`

Runs even when the capitals task was skipped. For each of the 27 capitals it:

1. Finds the next missing day (the day after the latest stored hour, or 2016-09-01 for a new state).
2. Requests the missing range from the Open-Meteo archive API, up to the cutoff plus one day (hours are in UTC, and local days at the end need the extra day).
3. Inserts the hourly rows and **commits that capital immediately**, so a later failure keeps the capitals already done.
4. Waits 10 seconds before the next capital, to stay under the API's rate limit.

Requests have a 10-second connect and a 60-second read timeout, and are retried (up to four times, with growing pauses) on timeouts, rate limits (429) and server errors (5xx). The table has a unique constraint on (state, observed time), which also protects against duplicates.

## The audit trail

Every task that writes a table adds a row to `audit.job_runs` (`started`, then `success` or `failed`, with the rows inserted and any error). To see the last ingestion:

```sql
select table_name, status, rows_inserted, try_number, error_message
from audit.job_runs
where schema_name = 'bronze'
order by started_at desc
limit 20;
```

## Checking the result

```sql
-- latest loaded date per source table
select 'orders' as table_name, max(left(order_purchase_timestamp, 10)) as latest from bronze.orders
union all
select 'weather_observations', max(left(observed_at, 10)) from bronze.weather_observations;

-- weather coverage: should be 27 states
select count(distinct state) from bronze.weather_observations;
```

## Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| A table loaded nothing | All files up to the cutoff are already loaded, or the run date is early. Compare `max(_source_key)` with the S3 listing. |
| `Could not connect to the endpoint URL` | No network (often right after the laptop wakes). Wait and clear the failed task. |
| `AccessDenied` on S3 | The reader keys in `airflow/.env` are wrong; see [aws_s3_setup.md](aws_s3_setup.md). |
| Weather task fails with a timeout | Open-Meteo was slow. It retries by itself; if the task still fails, clear it: it resumes from the first capital still missing. |
| The same file loads twice | It cannot: the file's S3 key is already in `_source_key`. A file with changed content under the same name is not reloaded; upload it under a new name. |
| `state_capitals` task shows as skipped | Normal after the first run. |

## Adding a new source table

1. Add its columns to `S3_TABLES_DICT` (CSV header order, and `split_by_date`).
2. Upload its files to S3 under `daily_uploads/<table>/`.
3. Declare it in `models/sources/sources.yml` and write its silver model.
4. Run the pipeline; the table is created on the first load.
