"""Regression cases for the forecast completeness query. Uses only temporary tables."""

import psycopg2
from check_results import INVALID_FORECAST

with psycopg2.connect() as conn, conn.cursor() as cur:
    cur.execute("CREATE TEMP TABLE current_replay_readings "
                "(substation_id text, event_time int, temperature float, humidity float)")
    cur.execute("CREATE TEMP TABLE current_forecast "
                "(substation_id text, event_time int, expected float)")
    cur.execute("INSERT INTO current_replay_readings VALUES ('A',1,20,60), ('A',2,NULL,60)")
    for forecasts, invalid in [
        ([(1, 45), (2, None)], False),
        ([(1, None), (2, None)], True),
        ([(1, 45)], True),
        ([(1, 45), (2, None), (3, 45)], True),
        ([(1, float("nan")), (2, None)], True),
        ([(1, float("inf")), (2, None)], True),
        ([(1, float("-inf")), (2, None)], True),
    ]:
        cur.execute("TRUNCATE current_forecast")
        cur.executemany("INSERT INTO current_forecast VALUES ('A', %s, %s)", forecasts)
        cur.execute(INVALID_FORECAST)
        assert cur.fetchone()[0] == invalid, forecasts
print("Forecast slot and prediction checks passed.")
