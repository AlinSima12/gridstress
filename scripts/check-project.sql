WITH expected AS (
 SELECT * FROM history WHERE source_date BETWEEN '2025-03-01' AND :'end_date'
), actual AS (
 SELECT * FROM readings WHERE source_date BETWEEN '2025-03-01' AND :'end_date'
)
SELECT count(*) > 0 AND bool_and(e.event_time IS NOT NULL AND a.event_time IS NOT NULL
 AND (to_jsonb(e) - 'expected' - 'delta') = (to_jsonb(a) - 'expected' - 'delta' - 'sent_at' - 'stored_at')
 AND (e.expected IS NULL) = (a.expected IS NULL) AND coalesce(abs(e.expected-a.expected),0)<1e-8
 AND (e.delta IS NULL) = (a.delta IS NULL) AND coalesce(abs(e.delta-a.delta),0)<1e-8) AS pass
FROM expected e FULL JOIN actual a USING(substation_id,event_time) \gset
\if :pass
SELECT count(*) AS readings,
 round((100.0 * count(*) FILTER (WHERE load_mw IS NOT NULL AND temperature IS NOT NULL AND humidity IS NOT NULL) / nullif(count(load_mw),0)),2) AS weather_match_percent,
 count(*) / nullif(extract(epoch FROM max(stored_at)-min(sent_at)),0) AS events_per_second,
 avg(stored_at-sent_at) AS mean_delay
FROM readings WHERE source_date BETWEEN '2025-03-01' AND :'end_date';
\else
\echo Batch and stream differ or replay is incomplete.
SELECT 1/0;
\endif
