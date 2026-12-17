#!/bin/bash

# Set the shell option to stop the run if a command fails
set -e
: "${API_DB_PASSWORD:?API_DB_PASSWORD manquant}"

# psql command to create the api reader role using the environment variables 
# the option -v ON_ERROR_STOP=1 is set so that the bash script stops if an error is raised with psql
psql -v ON_ERROR_STOP=1 \
     -v pw="$API_DB_PASSWORD" \
     -v db="$POSTGRES_DB" \
     --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'EOSQL'
SELECT format('CREATE ROLE api_reader LOGIN PASSWORD %L', :'pw') WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'api_reader') \gexec
GRANT CONNECT ON DATABASE :"db" TO api_reader;
CREATE SCHEMA IF NOT EXISTS analytics;
GRANT USAGE ON SCHEMA analytics TO api_reader;
ALTER ROLE api_reader SET default_transaction_read_only = on;
ALTER ROLE api_reader SET statement_timeout = '5s';
EOSQL
