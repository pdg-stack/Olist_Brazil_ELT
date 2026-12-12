# ADR 0004: A simulated clock: the run date minus 3,290 days

**Status:** accepted · **Date:** 2026-12

## Context
The Olist data covers September 2016 to October 2018, but the pipeline is meant to run daily and demonstrate scheduling, incremental loads and history tracking. Loading everything at once would hide all of that.

## Options considered
- **Shift the real run date back by a fixed number of days** (chosen).
- Load everything once with no daily behaviour: simplest, but nothing to schedule or to track over time.
- Replay each day with Airflow catch-up and a backfill: closer to a real backfill, but needs start and end dates for every run and removes the "one more day each real day" behaviour.
- Rewrite the dates in the data to look recent: realistic, but changes the data itself.

## Decision
`get_cutoff(run_date)` in `include/helper.py` returns the run date (or today in Asia/Kolkata) minus 3,290 days. 3,290 is exactly 470 weeks, so weekdays line up with the original data. Ingestion loads every file and weather day up to that date. An optional `run_date` parameter overrides "today".

## Rationale
- Each real day adds one simulated day of data, with no catch-up configuration.
- The data keeps its true historic dates, so seasons, holidays and weather stay correct.
- The same run date always gives the same cutoff, which makes runs repeatable and testable.

## Trade-offs
- Some orders already carry a delivery date after the simulated "today". Gold marks those as not yet observed and computes delay metrics only for deliveries that already happened.
- Some reviews are dated before their order, so on an early date a review can exist without its order (a `warn` test).
- Snapshot times are real time, not simulated time, so history from snapshots does not line up with order dates.
