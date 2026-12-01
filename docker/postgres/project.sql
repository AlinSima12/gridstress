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
CREATE TABLE IF NOT EXISTS replay_runs(id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, end_date date NOT NULL);
ALTER TABLE readings ADD COLUMN IF NOT EXISTS run_id bigint;
CREATE TABLE IF NOT EXISTS rejected_events(
 partition_id int, kafka_offset bigint, payload bytea, reason text NOT NULL,
 PRIMARY KEY(partition_id,kafka_offset)
);
REVOKE SELECT ON rejected_events FROM grafana_reader;
CREATE TABLE IF NOT EXISTS source_days(
 substation_id text, source_date date, expected int NOT NULL, unclear int NOT NULL,
 PRIMARY KEY(substation_id,source_date)
);
CREATE OR REPLACE VIEW daily_coverage AS
 SELECT d.*,count(r.event_time) AS received, count(r.load_mw) AS valid_readings,
        d.expected-d.unclear-count(r.event_time) AS missing,
        count(r.event_time)-count(r.load_mw) AS missing_or_invalid_load,
        count(r.event_time) FILTER(WHERE r.temperature IS NOT NULL AND r.humidity IS NOT NULL) AS weather_matches
 FROM source_days d JOIN (SELECT * FROM replay_runs ORDER BY id DESC LIMIT 1) run
 ON d.source_date BETWEEN DATE '2025-03-01' AND run.end_date
 LEFT JOIN readings r ON (r.substation_id,r.source_date,r.run_id)=(d.substation_id,d.source_date,run.id)
 GROUP BY d.substation_id,d.source_date;
GRANT SELECT ON daily_coverage TO grafana_reader;
CREATE OR REPLACE VIEW current_replay_readings AS
 SELECT r.* FROM readings r WHERE r.run_id = (SELECT max(id) FROM replay_runs);
GRANT SELECT ON current_replay_readings TO grafana_reader;
CREATE OR REPLACE VIEW combined AS SELECT event_time,sum(load_mw) AS demand_mw FROM readings
 GROUP BY event_time HAVING count(load_mw)=3;
GRANT SELECT ON baselines,history,readings,combined TO grafana_reader;
ALTER TABLE replay_runs ADD COLUMN IF NOT EXISTS model_version text;
CREATE TABLE IF NOT EXISTS demand_forecasts(
 run_id bigint REFERENCES replay_runs, substation_id text, event_time timestamptz,
 expected double precision, threshold double precision NOT NULL,
 PRIMARY KEY(run_id,substation_id,event_time)
);
CREATE OR REPLACE VIEW forecast_scores AS
 SELECT f.*, r.load_mw, r.expected AS median_expected, r.load_mw-f.expected AS delta,
        coalesce(abs(r.load_mw-f.expected)>f.threshold,false) AS alert
 FROM demand_forecasts f LEFT JOIN readings r USING(run_id,substation_id,event_time);
CREATE OR REPLACE VIEW current_forecast AS
 SELECT * FROM forecast_scores WHERE run_id=(SELECT max(id) FROM replay_runs);
CREATE OR REPLACE VIEW alerts AS
 SELECT r.* FROM readings r LEFT JOIN replay_runs run ON run.id=r.run_id
 WHERE run.model_version IS NULL AND r.alert
 UNION ALL
 SELECT r.substation_id,r.event_time,r.source_date,r.load_mw,r.temperature,r.humidity,
        f.expected,f.delta,f.threshold,f.alert,'ok'::text,run.model_version,
        r.sent_at,r.stored_at,r.run_id
 FROM forecast_scores f JOIN readings r USING(run_id,substation_id,event_time)
 JOIN replay_runs run ON run.id=f.run_id WHERE f.alert;
GRANT SELECT ON current_forecast,alerts TO grafana_reader;
COMMIT;
