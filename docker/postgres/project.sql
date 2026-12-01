BEGIN;
CREATE TABLE IF NOT EXISTS baselines(version text PRIMARY KEY, snapshot jsonb NOT NULL);
CREATE TABLE IF NOT EXISTS history(
 substation_id text NOT NULL, event_time timestamptz NOT NULL, source_date date NOT NULL,
 load_mw double precision CHECK(load_mw >= 0), temperature double precision, humidity double precision,
 expected double precision, delta double precision, threshold double precision, alert boolean NOT NULL,
 status text NOT NULL, version text REFERENCES baselines, PRIMARY KEY(substation_id,event_time)
);
CREATE TABLE IF NOT EXISTS readings(LIKE history INCLUDING ALL, sent_at timestamptz NOT NULL,
 stored_at timestamptz NOT NULL DEFAULT clock_timestamp());
CREATE OR REPLACE VIEW alerts AS SELECT * FROM readings WHERE alert;
CREATE OR REPLACE VIEW combined AS SELECT event_time,sum(load_mw) AS demand_mw FROM readings
 GROUP BY event_time HAVING count(load_mw)=3;
GRANT SELECT ON baselines,history,readings,alerts,combined TO grafana_reader;
COMMIT;
