#!/bin/bash
set -e

peer_sql() {
  PGPASSWORD="$POSTGRES_PASSWORD" PGCONNECT_TIMEOUT=2 \
    psql -h "$PEER" -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$1" 2>/dev/null
}
peer_is_primary() { [ "$(peer_sql 'SELECT NOT pg_is_in_recovery()')" = "t" ]; }

clone_peer() {
  echo "node: cloning $PEER with pg_basebackup"
  peer_sql "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='standby' AND NOT active" || true
  find "$PGDATA" -mindepth 1 -delete
  PGPASSWORD="$REPL_PASSWORD" pg_basebackup -h "$PEER" -U replicator -D "$PGDATA" -R -X stream -C -S standby
  chown -R postgres:postgres "$PGDATA"
  chmod 700 "$PGDATA"
}

if [ ! -f "$PGDATA/standby.signal" ]; then
  if [ ! -s "$PGDATA/PG_VERSION" ] && [ "$INITIAL_ROLE" = "replica" ]; then
    until peer_is_primary; do echo "node: waiting for primary $PEER"; sleep 1; done
    clone_peer
  else
    for _ in 1 2 3; do
      if peer_is_primary; then clone_peer; break; fi
      sleep 1
    done
  fi
fi

exec docker-entrypoint.sh postgres -c cluster_name="$NODE" \
  -c wal_level=replica -c hot_standby=on -c max_wal_senders=5 -c max_replication_slots=5 \
  -c max_slot_wal_keep_size=256MB -c max_connections=100 -c shared_buffers=64MB
