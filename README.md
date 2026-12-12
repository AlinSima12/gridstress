# GridStress Sydney

GridStress replays 15-minute electricity demand from three Sydney substations and flags readings that differ sharply from their weather-based forecast. The data measures demand in megawatts (MW). Equipment capacity is unavailable.

| Phase | What it does | Main tools |
| --- | --- | --- |
| Prepare | Validate Ausgrid CSVs and cache hourly Sydney temperature and humidity from Open-Meteo. | Python |
| Batch | Write cleaned history to Parquet, train a gradient-boosted tree forecast, and build a historical median for comparison. | Apache Spark, Spark ML, PostgreSQL |
| Replay | Write each day's forecasts before sending its recorded readings to Kafka. Spark checks and stores the incoming readings. | Python, Apache Kafka, Spark Structured Streaming, PostgreSQL |
| View and verify | Show demand, forecasts, alerts, and coverage. Check that the latest replay matches the batch results. | Grafana, Python, PostgreSQL |

## Run the Sydney pipeline

Run all commands from the repository root. Start Docker Desktop and install [uv](https://docs.astral.sh/uv/getting-started/installation/). About 6 GB of Docker memory is a starting point. The first run downloads container images, dependencies, and weather data.

### 1. Prepare the input

```sh
test -f .env || cp .env.example .env
docker compose config --quiet
uv run --locked python scripts/gridstress prepare
docker compose ps
```

The three CSVs are included. Set `AUSGRID_DATA_DIR` in `.env` only if you moved them. The file also lets you change the local ports and passwords before first startup. `--locked` tells uv to use the versions in `uv.lock`.

`prepare` starts PostgreSQL, Kafka, and Grafana. `docker compose ps` shows their status. List the raw CSV copies, cached weather, and normalized readings in the Docker data volume after preparation. See [Inspect the data lake](#inspect-the-data-lake) for what each file contains and how to read it.

```sh
docker compose run --rm -T --no-deps --entrypoint ls spark -l /data/lake /data/lake/raw
```

### 2. Build history and train the model

```sh
uv run --locked python scripts/gridstress batch
```

Open [GridStress Sydney](http://localhost:3000/d/gridstress-sydney). Sign in as `admin` with `GRAFANA_ADMIN_PASSWORD` from `.env` (default `gridstress_admin_local`). **Historical demand by temperature band** should now show results. Cleaned Parquet is in `/data/lake/clean`, and the model and its alert thresholds are in `/data/lake/models` inside the Spark container.

Spark trains on May 2024 through January 2025 using the station, Sydney time of day, weekday, month, temperature, and humidity. It sets each station's threshold so about 99% of February forecast errors fall within it. Replay uses recorded hourly weather in place of a weather forecast.

### 3. Replay March and watch the results

```sh
uv run --locked python scripts/gridstress replay --end 2025-03-31 --rate 30
```

- `--end` is the last Sydney source date, inclusive. Replay always starts on March 1, 2025. Choose `2025-03-31` (default) or `2025-04-29`.
- `--rate` is the target number of readings sent per second. It accepts a positive number and defaults to `100`. The measured rate can be lower because forecasting and storage take time.
- Replay starts the Sydney Spark stream and creates a new run each time. Run one replay at a time. To start only the stream, run `uv run --locked python scripts/gridstress stream` after the batch step.

Keep the [Sydney dashboard](http://localhost:3000/d/gridstress-sydney) open during replay. It defaults to March in the `Australia/Sydney` time zone with a 5-second refresh. For the longer replay, set the absolute range from `2025-03-01 00:00:00` to `2025-04-30 00:00:00` in that time zone. The source labels the final reading of each day `24:00`.

| To see | Look here |
| --- | --- |
| Forecasts and actual readings | **Predicted demand using recorded weather (MW)**. Each day's forecasts appear before its readings. |
| Forecast errors and alerts | **Difference from AI forecast (MW)** and **Unusual demand**. An alert appears when the absolute error exceeds the station's threshold. |
| Weather and total demand | **Sydney temperature (°C)** and **Combined demand (MW)**. A total appears when all three stations have a valid reading for the time slot. |
| Missing and received readings | **Replay coverage by Sydney source day**. It counts expected slots, arrivals, outstanding messages, unclear clock-change times, and missing or invalid values. |
| Streaming progress | Open the [Spark UI](http://localhost:4040) and select **Structured Streaming**, or run `docker compose logs -f spark`. Press Ctrl+C to stop following logs. |

### 4. Verify the replay

Run the check after the sender prints `Kafka acknowledged ... readings`.

```sh
uv run --locked python scripts/gridstress check 2025-03-31
```

Pass the same end date used for replay. If you leave it out, the check uses `2025-03-31`. Kafka can finish receiving messages while Spark is still storing them. If the run is incomplete, wait for the coverage panel to fill in and repeat the check.

The terminal reports the stored reading count, weather coverage, measured readings per second, average send-to-storage delay, and forecast error by station. The check compares the latest run's readings and median scores with batch history. It also checks forecast coverage and compares the two forecast methods using mean absolute error in MW. Lower values mean closer predictions.

In a previous March 1 to April 29 replay, the forecast and median errors were 4.043 and 6.792 MW for City Central, 3.189 and 5.672 MW for City North, and 3.460 and 6.609 MW for City South.

## Inspect the data lake

`/data/lake` is the path to the `lake_data` Docker volume inside the Spark container. Run the inspection commands from a temporary Spark container so they also work when the stream is stopped.

| Path under `/data/lake` | Created by | What it contains |
| --- | --- | --- |
| `raw/City Central 132_11kV FY25.csv` | `prepare` | City Central's original Ausgrid readings, with one row per day and 96 quarter-hour demand columns in MW. |
| `raw/City North 132_11kV FY25.csv` | `prepare` | City North's readings in the same format. |
| `raw/City South 132_11kV FY25.csv` | `prepare` | City South's readings in the same format. |
| `raw/weather.json` | `prepare` | Cached Open-Meteo response with hourly timestamps in UTC, temperature in °C, and relative humidity in percent. |
| `cells.jsonl` | `prepare` | One JSON record per source cell, including station, source date, slot label, UTC timestamp, MW, and data quality. |
| `clean/` | `batch` | The normalized readings in Parquet, a format Spark can query by column. Replay reads this directory. |
| `baseline.version` | `batch` | ID of the median benchmark the Sydney stream loads from the PostgreSQL `baselines` table. |
| `forecast.version` | `batch` | ID of the trained forecast model that a new replay loads from `models/`. |
| `models/` | `batch` | One directory per forecast model version, with the Spark model in `model/` and each station's alert threshold in `thresholds.json`. |
| `demo/` | Synthetic demo | Parquet archives of synthetic readings, stored under `batches/` by Spark batch ID. |

Open a shell in the temporary container from the repository root.

```sh
docker compose run --rm --no-deps --entrypoint sh spark
```

In that shell, show a header and one day from each CSV, three normalized readings, and the first three hours of weather.

```sh
head -n 2 /data/lake/raw/*.csv
head -n 3 /data/lake/cells.jsonl
python3 -c 'import json; data = json.load(open("/data/lake/raw/weather.json"))["hourly"]; print(json.dumps({key: values[:3] for key, values in data.items()}, indent=2))'
```

After `batch`, show the active version IDs, the active model's files, and its alert thresholds in MW.

```sh
printf 'Median benchmark: %s\nForecast model: %s\n' \
  "$(cat /data/lake/baseline.version)" "$(cat /data/lake/forecast.version)"
model_dir="/data/lake/models/$(cat /data/lake/forecast.version)"
ls -R "$model_dir/model"
python3 -m json.tool "$model_dir/thresholds.json"
```

Use Spark SQL to print five rows from the cleaned Parquet. Run the second query if you have run the synthetic demo. Type `exit` when done.

```sh
cd /tmp
/opt/spark/bin/spark-sql --master 'local[2]' --conf spark.sql.session.timeZone=UTC \
  -e 'SELECT * FROM parquet.`/data/lake/clean` LIMIT 5'
/opt/spark/bin/spark-sql --master 'local[2]' --conf spark.sql.session.timeZone=UTC \
  -e 'SELECT * FROM parquet.`/data/lake/demo/batches/batch-*` LIMIT 5'
```

## Inspect PostgreSQL and Kafka

Open a PostgreSQL prompt.

```sh
docker compose exec postgres psql -U gridstress -d gridstress
```

`-U` selects the database user and `-d` selects the database. Run these queries at the prompt. Type `\q` to exit.

```sql
SELECT * FROM history LIMIT 5;
SELECT version, snapshot->'groups'->>0 AS sample_median FROM baselines LIMIT 5;
SELECT * FROM replay_runs ORDER BY id DESC LIMIT 5;
SELECT * FROM current_replay_readings LIMIT 5;
SELECT * FROM current_forecast LIMIT 5;
SELECT * FROM daily_coverage LIMIT 5;
SELECT partition_id, kafka_offset, reason FROM rejected_events LIMIT 5;
```

These show batch history, saved median benchmarks, replay IDs, latest readings, forecasts and errors, daily coverage, and rejected Kafka messages. Use this command to inspect the partitions in the Sydney Kafka topic.

```sh
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --describe --topic gridstress.demand.v1
```

`--bootstrap-server` is the broker address inside Docker. `--topic` selects the Sydney stream.

## Run the optional synthetic connection test

With Docker running, run these commands to switch Spark to the demo stream. On a fresh checkout, this section can also run on its own.

```sh
test -f .env || cp .env.example .env
docker compose up -d --build
docker compose ps -a
docker compose run --rm demo-producer
uv run --locked python scripts/gridstress demo-check
```

The producer sends nine synthetic readings. The check should report nine unique rows. Open the [connection test dashboard](http://localhost:3000/d/gridstress-demo) to see them. They are also stored in PostgreSQL in `demo_readings` and archived as Parquet under `/data/lake/demo/batches`.

To return to Sydney after running its prepare and batch steps, run `uv run --locked python scripts/gridstress stream`.

## Stop or update the local setup

```sh
docker compose down
```

This stops the services and keeps the Docker volumes, including Kafka messages, PostgreSQL results, Parquet files, trained models, Spark checkpoints, connector downloads, and Grafana settings. PostgreSQL creates its database roles on first startup. Changing passwords in `.env` later requires updating the existing roles too.

To refresh prepared data or upgrade existing volumes, stop Spark first, then run preparation and batch in order. Run one prepare or batch job at a time.

```sh
docker compose stop spark
uv run --locked python scripts/gridstress prepare
uv run --locked python scripts/gridstress batch
```

Local ports default to Grafana `3000`, Spark UI `4040`, PostgreSQL `5433`, and Kafka `19092`. All bind to localhost. Use the port from `.env` if you changed it.

## Data and project materials

The three source files contain 104,832 demand cells, including 2,838 blanks. Cleaned Parquet keeps every source cell for review. Replay skips times that cannot be mapped to a unique timestamp during a daylight-saving change. Missing weather leaves a forecast gap. The three stations share one weather reference point. Network switching and metering gaps can also affect the readings. [Ausgrid source data](https://www.ausgrid.com.au/about-us/about-ausgrid/research-data-sets/distribution-zone-substation-data) · [Open-Meteo historical weather](https://open-meteo.com/en/docs/historical-weather-api)

See the [proposal](submission/proposal.md), [architecture](ARCHITECURE.md), [technical report and measured results](submission/report.md), and [presentation slides](submission/presentation.html). Open the slides in a browser and press Page Down to advance. The deck also prints to PDF.

For the live demo, show batch history, a replay alert with its forecast, coverage, and the check results. Each team member should explain a component and trace the data path. Record individual contributions and AI use. ChatGPT assisted with architecture, implementation, documentation, and checks.
