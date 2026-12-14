"""Verify that the synthetic connection test stored nine readings."""

import time
from contextlib import closing

import psycopg2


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
        check_demo(connection)
