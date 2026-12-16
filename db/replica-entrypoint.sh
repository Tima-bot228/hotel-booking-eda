#!/bin/bash
# Streaming replica for booking-db.
# On the first start the data directory is empty: copy the primary with pg_basebackup.
# -R writes standby.signal + primary_conninfo, so PostgreSQL starts as a read-only hot standby
# and keeps applying WAL records streamed from the primary (asynchronous physical replication).
set -e

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  echo "[replica] cloning primary booking-db ..."
  until pg_basebackup -h booking-db -p 5432 -U replicator -D "$PGDATA" -Fp -Xs -R -P; do
    echo "[replica] primary not ready yet, retrying in 3s"
    rm -rf "${PGDATA:?}"/*
    sleep 3
  done
  chmod 700 "$PGDATA"
  echo "[replica] base backup done, starting hot standby"
fi

exec postgres -c hot_standby=on
