#!/bin/sh
set -e

mkdir -p "$PGDATA"
chown -R postgres:postgres "$PGDATA"
chmod 700 "$PGDATA"

if [ ! -s "$PGDATA/PG_VERSION" ]; then
    echo "Cloning initial base backup from pg-primary..."
    rm -rf "${PGDATA:?}"/*
    PGPASSWORD="$REPL_PASSWORD" su-exec postgres pg_basebackup \
        -h pg-primary \
        -p 5432 \
        -U "$REPL_USER" \
        -D "$PGDATA" \
        -Fp -Xs -P -R \
        -S standby_slot
    echo "Base backup complete. Standby signal created."
fi

exec su-exec postgres postgres \
    -c hot_standby=on \
    -c hot_standby_feedback=on \
    -c recovery_min_apply_delay=6s
