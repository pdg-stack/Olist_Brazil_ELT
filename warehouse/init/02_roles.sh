#!/bin/bash
set -e

## This script is required to be run once per server and applies to all DBs automatically
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "postgres" <<-EOSQL
    DO \$body\$
    BEGIN
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '${EXTRACTOR_USER}') THEN
            CREATE ROLE "${EXTRACTOR_USER}" LOGIN PASSWORD '${EXTRACTOR_PASSWORD}';
        END IF;

        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '${DBT_USER}') THEN
            CREATE ROLE "${DBT_USER}" LOGIN PASSWORD '${DBT_PASSWORD}';
        END IF;

        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '${SUPERSET_USER}') THEN
            CREATE ROLE "${SUPERSET_USER}" LOGIN PASSWORD '${SUPERSET_PASSWORD}';
        END IF;
    END
    \$body\$;
EOSQL


## Assign schema owners and grant privileges for each database x user combination.
## The schemas themselves are created earlier by 01_databases.sql.
for db in analytics_dev analytics_staging analytics_prod; do
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$db" <<-EOSQL

    GRANT CONNECT ON DATABASE "${db}" TO "${EXTRACTOR_USER}", "${DBT_USER}", "${SUPERSET_USER}";

    ALTER SCHEMA bronze    OWNER TO "${EXTRACTOR_USER}";
    ALTER SCHEMA seeds     OWNER TO "${DBT_USER}";
    ALTER SCHEMA silver    OWNER TO "${DBT_USER}";
    ALTER SCHEMA gold      OWNER TO "${DBT_USER}";
    ALTER SCHEMA snapshots OWNER TO "${DBT_USER}";

    -- bronze: dbt reads everything, whoever created it
    GRANT USAGE ON SCHEMA bronze TO "${DBT_USER}";
    GRANT SELECT ON ALL TABLES IN SCHEMA bronze TO "${DBT_USER}";
    ALTER DEFAULT PRIVILEGES FOR ROLE "${EXTRACTOR_USER}" IN SCHEMA bronze GRANT SELECT ON TABLES TO "${DBT_USER}";
    ALTER DEFAULT PRIVILEGES FOR ROLE "${POSTGRES_USER}"  IN SCHEMA bronze GRANT SELECT ON TABLES TO "${DBT_USER}";

    -- bronze: extractor reads everything, whoever created it
    GRANT ALL ON ALL TABLES IN SCHEMA bronze TO "${EXTRACTOR_USER}";
    ALTER DEFAULT PRIVILEGES FOR ROLE "${POSTGRES_USER}" IN SCHEMA bronze GRANT ALL ON TABLES TO "${EXTRACTOR_USER}";

    -- seeds: extractor reads everything, whoever created it
    GRANT USAGE ON SCHEMA seeds TO "${EXTRACTOR_USER}";
    GRANT SELECT ON ALL TABLES IN SCHEMA seeds TO "${EXTRACTOR_USER}";
    ALTER DEFAULT PRIVILEGES FOR ROLE "${DBT_USER}"      IN SCHEMA seeds GRANT SELECT ON TABLES TO "${EXTRACTOR_USER}";
    ALTER DEFAULT PRIVILEGES FOR ROLE "${POSTGRES_USER}" IN SCHEMA seeds GRANT SELECT ON TABLES TO "${EXTRACTOR_USER}";

    -- seeds: dbt reads and writes everything, whoever created it
    GRANT ALL ON ALL TABLES IN SCHEMA seeds TO "${DBT_USER}";
    ALTER DEFAULT PRIVILEGES FOR ROLE "${POSTGRES_USER}" IN SCHEMA seeds GRANT ALL ON TABLES TO "${DBT_USER}";
    ALTER DEFAULT PRIVILEGES FOR ROLE "${EXTRACTOR_USER}" IN SCHEMA seeds GRANT ALL ON TABLES TO "${DBT_USER}";

    -- seeds: extractor may create tables (the lookups Airflow writes) and owns those it creates
    GRANT CREATE ON SCHEMA seeds TO "${EXTRACTOR_USER}";

    -- gold: superset reads everything, whoever created it
    GRANT USAGE ON SCHEMA gold TO "${SUPERSET_USER}";
    GRANT SELECT ON ALL TABLES IN SCHEMA gold TO "${SUPERSET_USER}";
    ALTER DEFAULT PRIVILEGES FOR ROLE "${DBT_USER}"       IN SCHEMA gold GRANT SELECT ON TABLES TO "${SUPERSET_USER}";
    ALTER DEFAULT PRIVILEGES FOR ROLE "${POSTGRES_USER}"  IN SCHEMA gold GRANT SELECT ON TABLES TO "${SUPERSET_USER}";

    -- audit: owned by the admin. Job roles can add, read and close rows, never delete them
    GRANT USAGE ON SCHEMA audit TO "${EXTRACTOR_USER}", "${DBT_USER}";
    GRANT SELECT, INSERT ON audit.job_runs TO "${EXTRACTOR_USER}", "${DBT_USER}";
    GRANT UPDATE (status, rows_inserted, rows_updated, rows_deleted, ended_at, error_message)
        ON audit.job_runs TO "${EXTRACTOR_USER}", "${DBT_USER}";
EOSQL
done