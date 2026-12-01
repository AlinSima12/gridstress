#!/bin/sh
set -eu

# Runs only when the PostgreSQL volume is first initialized.
psql --set=ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    --set=reader_password="$GRAFANA_DB_PASSWORD" <<'SQL'
CREATE TABLE demo_readings (
    substation_id text NOT NULL,
    event_time timestamptz NOT NULL,
    load_mw double precision NOT NULL CHECK (load_mw >= 0 AND load_mw < 'Infinity'::float8),
    ingested_at timestamptz NOT NULL,
    PRIMARY KEY (substation_id, event_time)
);
CREATE INDEX demo_readings_event_time_idx ON demo_readings (event_time);
COMMENT ON TABLE demo_readings IS 'Synthetic connection-test data, not measured Ausgrid demand.';

CREATE ROLE grafana_reader LOGIN PASSWORD :'reader_password';
GRANT CONNECT ON DATABASE gridstress TO grafana_reader;
GRANT USAGE ON SCHEMA public TO grafana_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO grafana_reader;
SQL
