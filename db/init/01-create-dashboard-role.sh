#!/bin/bash

# Set the shell option to stop the run if a command fails
set -e
: "${DASHBOARD_DB_PASSWORD:?DASHBOARD_DB_PASSWORD manquant}"

# psql command to create the dashboard role using the environment variables 
# the option -v ON_ERROR_STOP=1 is set so that the bash script stops if an error is raised with psql
psql -v ON_ERROR_STOP=1 \
     -v pw="$DASHBOARD_DB_PASSWORD" \
     -v db="$POSTGRES_DB" \
     --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'EOSQL'
SELECT format('CREATE ROLE dashboard_ro LOGIN PASSWORD %L', :'pw') WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'dashboard_ro') \gexec
GRANT CONNECT ON DATABASE :"db" TO dashboard_ro;
CREATE SCHEMA IF NOT EXISTS analytics;
GRANT USAGE ON SCHEMA analytics TO dashboard_ro;
ALTER ROLE dashboard_ro SET default_transaction_read_only = on;
ALTER ROLE dashboard_ro SET statement_timeout = '5s';
EOSQL
# Creates the role with the proper psw
# Grants the connect access to the base to the role
# Creates the analytics scheme if it does not exist (which would be the case the first time everything is built)
# Grants the role the right to use the analytics scheme, but it still needs to be granted the right to SELECT, this is done in the dbt_project.yml