# GridStress Sydney

GridStress compares demand at City Central, City North and City South with their historical demand under similar weather conditions. Operators can see unusual readings and gaps in coverage. Network switching and metering gaps affect results. The dataset contains no equipment capacity.

## Run the application

Start Docker Desktop and run these commands from this directory. The first run downloads container images, a Spark connector and historical weather. Run one preparation or batch job at a time. Stop the project stream before rebuilding a baseline.

```sh
scripts/gridstress prepare
scripts/gridstress batch
scripts/gridstress stream
scripts/gridstress replay --rate 100
scripts/gridstress check
```

Open [GridStress Sydney](http://localhost:3000/d/gridstress-sydney). Grafana uses the local admin credentials described below. If replay has finished sending but the check finds missing rows, wait for Spark to finish its pending batches and repeat the check. For the full comparison and recovery test, run the following. The replay rate is a target in readings per second.

```sh
scripts/gridstress replay --end 2025-04-29 --rate 500
docker compose restart spark
scripts/gridstress check 2025-04-29
scripts/gridstress replay --end 2025-04-29 --rate 500
scripts/gridstress check 2025-04-29
docker compose down
```

Wait for all batches after each replay. Compare runs over the same dates at 100 and 500 readings per second. Collect the metrics immediately after each backlog drains. The timing columns reflect the most recent replay of each key, so mixed replay windows give mixed timing results. Record the printed rate, mean send-to-storage delay and weather coverage alongside Docker memory and CPU settings. Use the Spark UI to see whether pending batches drain. The small driver-side database writer and one broker limit throughput. Adding Kafka partitions, Spark workers and partitioned database writes would address higher sustained volumes.

## Architecture and analytics

```text
Ausgrid CSVs + Open-Meteo JSON → raw volume → cleaned Spark Parquet
                                             ├─ batch → baseline and historical scores → PostgreSQL
                                             └─ paced Python replay → Kafka → Spark stream → PostgreSQL
                                                                                              ↓
                                                                                           Grafana
```

Spark batch uses May 2024 through January 2025 to calculate median MW for each station, Sydney hour, weekday/weekend, season and 5°C temperature band. Each group needs five distinct source dates. Sparse groups successively drop temperature, season and day type. February sets each station's 99th percentile absolute difference. March through 29 April is held out. Spark stores the baseline by content hash and shares the scoring code across both paths. An alert requires usable demand, weather, baseline and threshold.

The three source files contain 104,832 cells and 2,838 blanks. The cleaned Parquet retains all cells with their labels and source dates. Ambiguous and nonexistent Sydney times stay there for review. They cannot be assigned a unique stream timestamp. Combined demand requires three valid station readings. Weather describes one reference point for all three stations. Source data comes from [Ausgrid](https://www.ausgrid.com.au/about-us/about-ausgrid/research-data-sets/distribution-zone-substation-data) and the [Open-Meteo historical weather API](https://open-meteo.com/en/docs/historical-weather-api).

Run `python3 scripts/test-prepare.py` to verify source accounting and daylight-saving handling. Run `docker compose run --rm -T --no-deps spark --master "local[2]" /opt/gridstress/jobs/check_scoring.py` to test six scoring cases. The database comparison checks every held-out key, status, score and alert after replay. Use the default Compose configuration below for the separate synthetic connection test. Return to the real stream with `scripts/gridstress stream`.

## Semester delivery

For the proposal, record the participating students and actual responsibilities. For the architecture review, use the diagram above and the revised review. For the progress demo, show real history, replay and one measured result with its coverage. For the final report and slides, include a demand–temperature finding, a flagged reading with its baseline, parity and recovery results, and the measured replay rates. Each team member must participate live and be ready to explain the whole data path. Record actual individual contributions and AI use. ChatGPT assisted with the architecture, pipeline implementation, documentation and checks.

## Start the synthetic connection test

Run these commands from this folder with Docker Desktop running. Docker needs
access to Docker Hub and Maven Central on the first run. Around 6 GB of memory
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
sh scripts/check-demo.sh
```

The producer sends nine synthetic readings for City Central, City North and
City South. They are examples, not actual Ausgrid measurements. Spark stores
them in `demo_readings` and archives each batch as Parquet. The producer uses
Kafka's bundled CLI for this test; the actual CSV replay producer will be Python.

Open [Grafana](http://localhost:3000/d/gridstress-demo) and log in with `admin`
and the `GRAFANA_ADMIN_PASSWORD` from `.env` (default `gridstress_admin_local`).
The PostgreSQL data source and demo dashboard are provisioned automatically.
The dashboard opens at the historical demo dates, rather than the current time.

Run the producer again and rerun the check: the table should still have nine
rows. To check recovery, restart Spark, run the producer again and check again:

```sh
docker compose restart spark
docker compose run --rm demo-producer
sh scripts/check-demo.sh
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
