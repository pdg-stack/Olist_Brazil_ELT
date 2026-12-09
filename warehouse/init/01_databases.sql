-- Creates the analytics databases, then the schemas and tables inside each one.
-- Roles, schema ownership and permissions are handled afterwards by 02_roles.sh.

SELECT 'CREATE DATABASE analytics_dev'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'analytics_dev')
\gexec

SELECT 'CREATE DATABASE analytics_staging'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'analytics_staging')
\gexec

SELECT 'CREATE DATABASE analytics_prod'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'analytics_prod')
\gexec

-- Schemas belong to one database, so connect to each and run the same definitions.
-- \ir reads a file relative to this one. Postgres does not auto-run files in subfolders.
\connect analytics_dev
\ir include/schemas.sql

\connect analytics_staging
\ir include/schemas.sql

\connect analytics_prod
\ir include/schemas.sql
