# Architecture decision records

Each record explains one major technology or design choice: the context, the options considered, the decision, why it was taken and what it costs. Records are numbered in the order the decisions were made; once accepted they are not edited, and a changed decision gets a new record that supersedes the old one.

| ADR | Decision |
|---|---|
| [0001](0001-postgres-warehouse-one-server-three-databases.md) | Postgres as the warehouse: one server, one database per environment |
| [0002](0002-airflow-with-dbt-in-separate-venv.md) | Airflow on Astro with dbt in its own virtual environment, one task per dbt step |
| [0003](0003-s3-daily-files-and-insert-only-bronze.md) | Daily files in S3 and an insert-only bronze layer |
| [0004](0004-simulated-clock.md) | A simulated clock: the run date minus 3,290 days |
| [0005](0005-weather-for-state-capitals.md) | Weather from Open-Meteo for the 27 state capitals only |
| [0006](0006-silver-sync-strategy-and-scd2.md) | Silver updated in place with a `sync` strategy, watermarks and SCD type 2 snapshots |
| [0007](0007-gold-star-schema-with-contracts.md) | Gold as a star schema with enforced contracts |
| [0008](0008-audit-job-runs-single-source.md) | `audit.job_runs` as the single record of table-level outcomes |
| [0009](0009-parent-child-dags-and-branch-check.md) | A parent DAG with child DAGs, an environment parameter and a branch check |
| [0010](0010-superset-own-metadata-db-and-manual-dashboard-import.md) | Superset with its own metadata database; the dashboard exported as a file and imported by hand |
| [0011](0011-light-ci-and-branch-rulesets.md) | Two light CI checks and branch rulesets |
