#!/bin/bash
# Runs once, when the primary is initialised.
# Creates the role used by the replica and allows it to connect for replication.
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-'EOSQL'
  CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replicator123';
EOSQL

echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"
