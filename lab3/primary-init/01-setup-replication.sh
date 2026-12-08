#!/bin/sh
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE ROLE ${REPL_USER} WITH REPLICATION LOGIN ENCRYPTED PASSWORD '${REPL_PASSWORD}';
    SELECT pg_create_physical_replication_slot('standby_slot');

    CREATE TABLE IF NOT EXISTS sensor_readings (
        id BIGSERIAL PRIMARY KEY,
        sensor_code VARCHAR(32) NOT NULL,
        metric_type VARCHAR(32) NOT NULL,
        reading_value NUMERIC(8, 2) NOT NULL,
        unit VARCHAR(16) NOT NULL,
        note TEXT,
        recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );

    INSERT INTO sensor_readings (sensor_code, metric_type, reading_value, unit, note)
    VALUES
        ('DC-RACK-01', 'Температура', 22.40, '°C', 'Стартовое показание при инициализации кластера'),
        ('DC-RACK-02', 'Влажность', 44.10, '%', 'Стартовое показание при инициализации кластера');
EOSQL

echo "host replication ${REPL_USER} 0.0.0.0/0 scram-sha-256" >> "$PGDATA/pg_hba.conf"
echo "host all all 0.0.0.0/0 scram-sha-256" >> "$PGDATA/pg_hba.conf"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -c "SELECT pg_reload_conf();"
