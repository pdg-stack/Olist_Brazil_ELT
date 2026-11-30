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


## Create schemas and grant privileges for each database x user combination
for db in analytics_dev analytics_staging analytics_prod; do
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$db" <<-EOSQL

    GRANT CONNECT ON DATABASE "${db}" TO "${EXTRACTOR_USER}", "${DBT_USER}", "${SUPERSET_USER}";

    CREATE SCHEMA IF NOT EXISTS bronze    AUTHORIZATION "${EXTRACTOR_USER}";
    CREATE SCHEMA IF NOT EXISTS seeds     AUTHORIZATION "${DBT_USER}";
    CREATE SCHEMA IF NOT EXISTS silver    AUTHORIZATION "${DBT_USER}";
    CREATE SCHEMA IF NOT EXISTS gold      AUTHORIZATION "${DBT_USER}";
    CREATE SCHEMA IF NOT EXISTS snapshots AUTHORIZATION "${DBT_USER}";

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

    -- seeds: dbt reads everything, whoever created it  
    GRANT ALL ON ALL TABLES IN SCHEMA seeds TO "${DBT_USER}";
    ALTER DEFAULT PRIVILEGES FOR ROLE "${POSTGRES_USER}" IN SCHEMA seeds GRANT ALL ON TABLES TO "${DBT_USER}";

    -- gold: superset reads everything, whoever created it
    GRANT USAGE ON SCHEMA gold TO "${SUPERSET_USER}";
    GRANT SELECT ON ALL TABLES IN SCHEMA gold TO "${SUPERSET_USER}";
    ALTER DEFAULT PRIVILEGES FOR ROLE "${DBT_USER}"       IN SCHEMA gold GRANT SELECT ON TABLES TO "${SUPERSET_USER}";
    ALTER DEFAULT PRIVILEGES FOR ROLE "${POSTGRES_USER}"  IN SCHEMA gold GRANT SELECT ON TABLES TO "${SUPERSET_USER}";
EOSQL
done