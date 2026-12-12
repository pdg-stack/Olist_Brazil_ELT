# ADR 0003: Daily files in S3 and an insert-only bronze layer

**Status:** accepted · **Date:** 2026-12

## Context
The dataset is a one-off download, but the pipeline must behave like a daily feed. Raw data must be kept as received, re-running a load must never create duplicates, and the source files should live somewhere durable that Airflow can read with least privilege.

## Options considered
- **Stage the data in S3 as one file per table per day, and load it into an insert-only bronze layer with a record of the files already loaded** (chosen).
- Load straight from the downloaded CSVs into Postgres: fewer parts, but no daily feed and nothing realistic to read from.
- Overwrite bronze tables on every run: simple, but loses the raw history and makes failures harder to investigate.
- Upsert into bronze: removes duplicates early, but hides what was actually received.

## Decision
`scripts/stage_data_s3.py` splits the transactional tables into daily files (`date_YYYY-MM-DD`) and uploads everything to a private bucket. The `ingest_olist_bronze` DAG appends each file that has not been loaded yet to bronze. Bronze columns are all text, with `_source_key` (the S3 key), `task_instance_id` and `_created_at` added. Bronze rows are never updated or deleted.

## Rationale
- Bronze is a faithful, replayable copy of what arrived, and every row says which file and which task run it came from.
- Remembering the loaded S3 keys makes re-runs safe and keeps the daily feed incremental.
- Typing, de-duplication and renaming happen later in silver, where they are tested and can be changed without touching the raw data.

## Trade-offs
- Bronze grows with every reloaded or corrected file; silver must keep only the latest row per key.
- Text columns make bronze larger and unchecked: bad values show up only when silver casts them.
- A changed file with the same name is not reloaded; changes must arrive as a new file (the sellers test file works this way).
