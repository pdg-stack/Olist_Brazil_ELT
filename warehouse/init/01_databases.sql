
SELECT 'CREATE DATABASE analytics_dev'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'analytics_dev')
\gexec

SELECT 'CREATE DATABASE analytics_staging'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'analytics_staging')
\gexec

SELECT 'CREATE DATABASE analytics_prod'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'analytics_prod')
\gexec