#!/bin/bash
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE DATABASE hoopmatch_match;
    CREATE DATABASE hoopmatch_rating;
    CREATE DATABASE hoopmatch_notification;
EOSQL
