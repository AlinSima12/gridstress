#!/bin/sh
set -eu

# Run from the folder containing compose.yaml after the demo producer exits.
attempt=0
while [ "$attempt" -lt 30 ]; do
    count=$(docker compose exec -T postgres psql -U gridstress -d gridstress -Atc \
        'SELECT count(*) FROM demo_readings;')
    if [ "$count" = 9 ]; then
        echo 'Demo passed: nine unique readings are stored in PostgreSQL.'
        exit 0
    fi
    attempt=$((attempt + 1))
    sleep 2
done

echo "Expected 9 demo rows; found $count. Check docker compose logs spark." >&2
exit 1
