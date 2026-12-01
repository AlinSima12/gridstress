"""Check the latest replay against batch results, or count synthetic readings."""

import sys
import time
from contextlib import closing
from datetime import date

import psycopg2

COMPARE = """
WITH expected AS (
 SELECT * FROM history WHERE source_date BETWEEN '2025-03-01' AND %(end)s
), actual AS (
 SELECT * FROM current_replay_readings WHERE source_date BETWEEN '2025-03-01' AND %(end)s
)
SELECT count(*) > 0 AND bool_and(e.event_time IS NOT NULL AND a.event_time IS NOT NULL
 AND (to_jsonb(e) - 'expected' - 'delta') = (to_jsonb(a) - 'expected' - 'delta' - 'sent_at' - 'stored_at' - 'run_id')
 AND (e.expected IS NULL) = (a.expected IS NULL) AND coalesce(abs(e.expected-a.expected),0)<1e-8
 AND (e.delta IS NULL) = (a.delta IS NULL) AND coalesce(abs(e.delta-a.delta),0)<1e-8) AS pass
FROM expected e FULL JOIN actual a USING(substation_id,event_time)
"""

INVALID_FORECAST = """
SELECT EXISTS (
    SELECT 1 FROM current_replay_readings r FULL JOIN current_forecast f
        USING (substation_id,event_time)
    WHERE r.event_time IS NULL OR f.event_time IS NULL
       OR CASE WHEN r.temperature IS NOT NULL AND r.humidity IS NOT NULL
          THEN (f.expected > '-Infinity' AND f.expected < 'Infinity') IS NOT TRUE
          ELSE f.expected IS NOT NULL END
)
"""

METRICS = """
SELECT count(*) AS readings,
 round((100.0 * count(*) FILTER (WHERE load_mw IS NOT NULL AND temperature IS NOT NULL AND humidity IS NOT NULL) / nullif(count(load_mw),0)),2) AS weather_match_percent,
 count(*) / nullif(extract(epoch FROM max(stored_at)-min(sent_at)),0) AS events_per_second,
 avg(stored_at-sent_at) AS mean_delay
FROM current_replay_readings WHERE source_date BETWEEN '2025-03-01' AND %(end)s
"""


def check_replay(conn, end):
    conn.set_session(isolation_level="REPEATABLE READ", readonly=True)
    with conn, conn.cursor() as cur:
        cur.execute("SELECT end_date,model_version FROM replay_runs ORDER BY id DESC LIMIT 1")
        latest = cur.fetchone()
        if latest is None or latest[0] != date.fromisoformat(end):
            raise SystemExit("Latest replay does not have the requested end date")
        params = {"end": latest[0]}
        cur.execute(COMPARE, params)
        if not cur.fetchone()[0]:
            raise SystemExit("Latest replay is incomplete or differs from history")
        cur.execute(METRICS, params)
        for column, value in zip(cur.description, cur.fetchone(), strict=True):
            print(f"{column.name}: {value}")
        if latest[1] is not None:
            cur.execute(INVALID_FORECAST)
            if cur.fetchone()[0]:
                raise SystemExit("Daily forecasts have missing or extra slots, or invalid predictions")
            cur.execute("""SELECT substation_id,
                                  count(delta) FILTER (WHERE median_expected IS NOT NULL),
                                  avg(abs(delta)) FILTER (WHERE median_expected IS NOT NULL),
                                  avg(abs(load_mw-median_expected)) FILTER (WHERE expected IS NOT NULL)
                           FROM current_forecast
                           GROUP BY substation_id ORDER BY substation_id""")
            for station, count, ai, median in cur:
                if count:
                    print(f"{station}: {count} matched, AI MAE {ai:.3f} MW, median MAE {median:.3f} MW")
                else:
                    print(f"{station}: 0 matched, MAE unavailable")



def check_demo(conn):
    conn.autocommit = True
    with conn.cursor() as cur:
        for _ in range(30):
            cur.execute("SELECT count(*) FROM demo_readings")
            count = cur.fetchone()[0]
            if count == 9:
                print("Demo passed: nine unique readings are stored in PostgreSQL.")
                return
            time.sleep(2)
    raise SystemExit(f"Expected 9 demo rows; found {count}. Check docker compose logs spark.")


if __name__ == "__main__":
    with closing(psycopg2.connect(connect_timeout=10)) as connection:
        if sys.argv[1] == "demo":
            check_demo(connection)
        else:
            check_replay(connection, sys.argv[1])
