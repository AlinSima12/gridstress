# GridStress Sydney

GridStress compares demand at City Central, City North and City South with their historical demand under similar weather conditions. Operators can see unusual readings and gaps in coverage. Network switching and metering gaps affect results. The dataset contains no equipment capacity.

## Run the application

Install [uv](https://docs.astral.sh/uv/getting-started/installation/) and start Docker Desktop. Run these commands from this directory. The first run downloads container images, a Spark connector and historical weather.

```sh
uv run --locked python scripts/gridstress prepare
uv run --locked python scripts/gridstress batch
uv run --locked python scripts/gridstress replay --rate 30
```

Open [GridStress Sydney](http://localhost:3000/d/gridstress-sydney). Select March 2025 in the Sydney time zone and refresh every 5 seconds. Each replay starts the Sydney stream if needed and opens a new run. The forecast panel shows each Sydney source day before its first meter reading is sent. Actual readings and unusual-demand alerts fill in as Spark stores batches. The historical demand panel stays populated. Starting a new replay requires no deletion of stored readings.

```sh
uv run --locked python scripts/gridstress check
```

Replay reports when Kafka has received all readings. Spark can still have work to do. If the check reports an incomplete run, wait and repeat it. For the full comparison and recovery test, start the first command in one terminal and run the restart from a second terminal once Grafana shows new readings.

```sh
uv run --locked python scripts/gridstress replay --end 2025-04-29 --rate 100
```

```sh
docker compose restart spark
```

After the sender returns successfully, run the check until it passes. Then run the second replay and check it.

```sh
uv run --locked python scripts/gridstress check 2025-04-29
uv run --locked python scripts/gridstress replay --end 2025-04-29 --rate 500
uv run --locked python scripts/gridstress check 2025-04-29
```

To upgrade existing volumes, stop the stream with `docker compose stop spark`, then run the prepare and batch commands above once. Prepare adds the forecast tables and updates the image. Batch trains the model. Previous replay runs have no issued AI forecasts. Run one preparation or batch job at a time.

Wait for all batches after each replay. Compare runs over the same dates at 100 and 500 readings per second. Collect the metrics immediately after each backlog drains. The check requires every expected key from the latest registered replay and the same end date. Previous rows cannot satisfy it. The coverage panel counts whole Sydney source days and shows expected slots, arrivals, outstanding messages, unclear timestamps and missing values. Rejected Kafka messages are kept in PostgreSQL in rejected_events with their partition, offset and reason. Record the printed rate, mean send-to-storage delay and weather coverage alongside Docker memory and CPU settings. Use the Spark UI to see whether pending batches drain. The small driver-side database writer and one broker limit throughput. Adding Kafka partitions, Spark workers and partitioned database writes would address higher sustained volumes.

## Architecture and analytics

```text
Ausgrid demand + recorded weather → Spark batch → trained model and median benchmark
Trained model + each replay day's calendar and weather → PostgreSQL daily forecasts
Recorded readings → paced Python sender → Kafka → Spark stream → PostgreSQL actuals
Grafana → compares each actual reading with its issued forecast
```

Spark trains a gradient-boosted tree model on May 2024 through January 2025, using station, Sydney quarter-hour, weekday, month, temperature and humidity. February sets a separate alert threshold for each station at the 99th percentile of its absolute prediction errors. Model files and thresholds share a version in the lake. Replay pins that version when it starts.

For the simulation, recorded hourly Sydney weather stands in for a perfect weather forecast. At the start of each replay day the model predicts the three stations’ 15-minute demand using the calendar and weather. It publishes the full day to PostgreSQL before sending its meter readings. Slots follow the source’s 00:15 through 24:00 convention. Unclear daylight-saving times are skipped. Missing weather leaves a forecast gap. Grafana flags valid readings when the absolute difference from their issued forecast exceeds the calibrated threshold.

The original median method remains the benchmark in the batch and stream score tables. After replay, `check` compares the AI and median methods on the same valid readings and prints each station’s mean absolute error in MW. Smaller values mean closer predictions. Results measure error with known weather. To run the training-cutoff and calendar checks, use `docker compose run --rm -T --no-deps spark --master "local[2]" /opt/gridstress/jobs/check_forecast.py`.

On the March 1 to April 29 replay, the mean absolute errors in MW were:

| Station | Valid readings compared | AI forecast | Median benchmark |
| --- | ---: | ---: | ---: |
| City Central | 5,684 | 4.043 | 6.792 |
| City North | 5,755 | 3.189 | 5.672 |
| City South | 5,755 | 3.460 | 6.609 |

The three source files contain 104,832 cells and 2,838 blanks. The cleaned Parquet retains all cells with their labels and source dates. Ambiguous and nonexistent Sydney times stay there for review. They cannot be assigned a unique stream timestamp. Combined demand requires three valid station readings. Weather describes one reference point for all three stations. Source data comes from [Ausgrid](https://www.ausgrid.com.au/about-us/about-ausgrid/research-data-sets/distribution-zone-substation-data) and the [Open-Meteo historical weather API](https://open-meteo.com/en/docs/historical-weather-api).

Run `uv run --locked python scripts/test-prepare.py` to verify source accounting and daylight-saving handling. Run `docker compose run --rm -T --no-deps spark --master "local[2]" /opt/gridstress/jobs/check_scoring.py` to test six scoring cases. The database comparison checks every held-out key, status, score and alert after replay. Use the default Compose configuration below for the separate synthetic connection test. Return to the real stream with `uv run --locked python scripts/gridstress stream`.

## Semester delivery

For the proposal, record the participating students and actual responsibilities. For the architecture review, use the diagram above and the revised review. For the progress demo, show real history, replay and one measured result with its coverage. For the final report and slides, include a demand–temperature finding, a flagged reading with its baseline, parity and recovery results, and the measured replay rates. Each team member must participate live and be ready to explain the whole data path. Record actual individual contributions and AI use. ChatGPT assisted with the architecture, pipeline implementation, documentation and checks.

## Start the synthetic connection test

Run these commands from this folder with Docker Desktop running. The first run
downloads images from Docker Hub and GitHub Container Registry, Python packages
from PyPI, and the Spark connector from Maven Central. Around 6 GB of memory
allocated to Docker is a reasonable starting point for this local setup.

```sh
cp .env.example .env
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
docker compose logs -f spark
```

The sample passwords are for local development. All published ports bind to
localhost. Edit `.env` before the first start if different passwords or ports
are needed. If the CSV folder is elsewhere, update `AUSGRID_DATA_DIR`.

Kafka uses one broker in KRaft mode, so ZooKeeper is not needed. Spark runs in
`local[2]` mode rather than a separate master and worker cluster. The Spark Kafka
connector is downloaded at first startup and kept in a named cache volume.

## Run the connection test

```sh
docker compose run --rm demo-producer
uv run --locked python scripts/gridstress demo-check
```

The producer sends nine synthetic readings for City Central, City North and
City South. Spark stores them in `demo_readings` and archives each batch as
Parquet. The demo and Sydney replay use the same Python Kafka sender.

Open [Grafana](http://localhost:3000/d/gridstress-demo) and log in with `admin`
and the `GRAFANA_ADMIN_PASSWORD` from `.env` (default `gridstress_admin_local`).
The PostgreSQL data source and demo dashboard are provisioned automatically.
The dashboard opens at the historical demo dates, rather than the current time.

Run the producer again and rerun the check: the table should still have nine
rows. To check recovery, restart Spark, run the producer again and check again:

```sh
docker compose restart spark
docker compose run --rm demo-producer
uv run --locked python scripts/gridstress demo-check
```

Check stored data directly:

```sh
docker compose exec postgres psql -U gridstress -d gridstress \
  -c 'SELECT * FROM demo_readings ORDER BY event_time, substation_id;'
```

| Service | Address from the host | Address inside Compose |
| --- | --- | --- |
| Grafana | `http://localhost:3000` | `grafana:3000` |
| Spark UI | `http://localhost:4040` | `spark:4040` |
| PostgreSQL | `localhost:5433` | `postgres:5432` |
| Kafka | `localhost:19092` | `kafka:9092` |

The addresses above use the default ports. The Spark UI is available after the
job starts; its health check confirms the UI is reachable, not that every batch
has completed.

## Storage and shutdown

`docker compose down` stops the services and keeps the named volumes:

- `kafka_data`: messages and broker metadata.
- `postgres_data`: processed results and database users.
- `lake_data`: archived demo batches; later raw weather and cleaned history.
- `spark_checkpoints`: stream offsets and progress.
- `spark_ivy`: downloaded Spark connector dependencies.
- `grafana_data`: Grafana settings.

PostgreSQL initialization runs once on an empty volume. Changing passwords in
`.env` later does not update existing database roles. Changing a Kafka cluster
ID after initialization also requires a matching data volume.

Parquet writes and PostgreSQL writes are separate operations. Retries overwrite
the same batch path and upsert the same reading keys, but the two outputs are
not an atomic transaction. The local sink writes through the Spark driver.

## Configuration references

- [Apache Kafka Docker example](https://github.com/apache/kafka/blob/trunk/docker/examples/docker-compose-files/single-node/plaintext/docker-compose.yml)
- [Official Spark image tags](https://github.com/docker-library/official-images/blob/master/library/spark)
- [Spark Kafka integration](https://spark.apache.org/docs/4.1.4/streaming/structured-streaming-kafka-integration.html)
- [PostgreSQL Docker image](https://hub.docker.com/_/postgres)
- [Grafana provisioning](https://grafana.com/docs/grafana/latest/administration/provisioning/)

AI use: ChatGPT helped draft this starter configuration and demo code.

## Submission materials

Read the [project proposal](submission/proposal.md) and [technical report](submission/report.md) and open the [presentation slides](submission/presentation.html) in a browser. Use Page Down to advance. The HTML deck also prints to PDF. In the live demonstration, each team member should explain a component and trace the complete data path.
