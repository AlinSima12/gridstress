# Task 4 · Docker Compose, Kafka replay, and Spark streaming

Your part is to **turn saved meter readings into a stream and get them into PostgreSQL**. You start the Sydney stream, run the replay, explain what Kafka and Spark each do, and show that the readings have arrived. The replay also coordinates a separate path for the forecasts so they are available before the actual readings.

> I run the historical replay and the streaming job. The replay sends recorded meter readings to Kafka at a controlled speed. Spark reads them in small batches, checks them, adds weather, and writes them to PostgreSQL. I can show that Kafka accepted the readings and that Spark finished storing them.

## Where your part starts and ends

| Handoff | What you need to explain |
| --- | --- |
| Member 2 → you | The batch job gives you cleaned readings in `/data/lake/clean`. It also saves historical readings in PostgreSQL's `history` table for Grafana. |
| Member 3 → you | The trained model and its station thresholds are saved in the data lake. Replay loads one version at the start and uses it to forecast each day's demand before sending that day's meter readings. Member 3 explains how the model learns. You explain when the forecasts are written and where they go. |
| You → Member 5 | The replay writes forecasts to `demand_forecasts`. Spark writes actual readings to `readings` and bad messages to `rejected_events`. Member 5 explains the database views, Grafana panels, and replay coverage. You show how the rows got there. |

## Files to read in order

| Priority | File | What to look at |
| --- | --- | --- |
| 1 | [scripts/gridstress](../scripts/gridstress#L19) | Follow the `prepare`, `stream`, and `replay` branches. See where the Kafka topic is created and how the wrapper starts the long-running stream and the temporary replay job. |
| 2 | [compose.yaml](../compose.yaml#L4) | Find Kafka's internal and host addresses, Spark's environment and mounts, and the Spark UI health check. The base Spark command runs the synthetic demo. |
| 3 | [compose.project.yaml](../compose.project.yaml) | This small override switches the Spark service to `project.py stream`. It adds the Spark Kafka connector and uses Spark's local mode with two worker threads. |
| 4 | [jobs/project.py · replay](../jobs/project.py) | Follow the cleaned Parquet read, run ID, forecast write, pacing, and JSON sent to Kafka. |
| 5 | [jobs/send_kafka.py](../jobs/send_kafka.py#L10) | Read how the producer checks the topic, sends messages, handles delivery errors, and waits for acknowledgments before reporting success. |
| 6 | [jobs/project.py · stream](../jobs/project.py) | Follow the Kafka read, JSON parsing, batch validation, duplicate handling, weather join, and checkpoint. |
| 7 | [docker/postgres/project.sql](../docker/postgres/project.sql) | Find `readings`, `replay_runs`, `rejected_events`, and `demand_forecasts`. Follow how `current_replay_readings`, `current_forecast`, and `daily_coverage` show the latest run. |

For the handoffs, skim [the preparation code](../jobs/prepare.py#L24) for timestamps and quality labels, [the forecast code](../jobs/forecast.py#L48) for model loading and daily predictions, and [the Grafana dashboard](../docker/grafana/dashboards/sydney.json) for the actual SQL behind the panels. The [Spark Dockerfile](../docker/spark/Dockerfile) and [Python dependencies](../pyproject.toml) show where the Kafka and PostgreSQL Python clients come from. [.env.example](../.env.example) lists the host ports and dataset path. The [architecture diagram](../ARCHITECTURE.md#data-pipeline) shows the whole project.

## Trace one reading through your part

```text
Cleaned Parquet → replay job → Kafka → Spark streaming job → PostgreSQL → Grafana
                    └─ daily forecast ────────────────────→ PostgreSQL
```

1. **Start the stream.** `scripts/gridstress replay` applies both Compose files and starts the Sydney Spark service. It waits for the service health check, which checks whether the Spark UI responds inside the container. A separate, temporary Spark job runs the replay producer.
2. **Register the run and write the forecast.** The producer reads March 1 through the chosen end date from cleaned Parquet. It filters out records with no usable timestamp, sorts the rest by timestamp and station, and registers a run ID and model version in PostgreSQL. When it reaches a new Sydney source day, it writes that day's forecast slots before sending the day's first actual reading. The model uses recorded hourly weather as the weather assumed available in advance.
3. **Send the actual reading.** Replay adds the run ID and the current UTC send time. It sends the record as JSON to `gridstress.demand.v1`. A message identifies the station, source date, slot label, reading timestamp, demand value when present, and data quality. The producer waits for Kafka's delivery results before it prints `Kafka acknowledged ... readings`.
4. **Read and validate a small batch.** Spark subscribes from inside Docker at `kafka:9092`. It reads up to 1,000 Kafka offsets per trigger, parses the JSON, and checks the station, dates, timestamps, replay ID when present, and consistency of demand and quality. Bad messages go to `rejected_events` with their partition, offset, and reason.
5. **Store the reading.** Spark picks one valid message per station and reading timestamp within the batch, preferring the higher run ID and then the later send time. It adds hourly weather. PostgreSQL inserts or updates by station and reading time. The write rule prevents an older message from replacing a newer replay's reading.
6. **Show it in Grafana.** PostgreSQL matches the actual to its forecast by run ID, station, and timestamp. The dashboard can show a forecast before the actual exists. Once Spark writes the actual, the comparison view can show the difference and flag an unusual value.

### Terms to explain in your own words

| Term | What it means here |
| --- | --- |
| Topic, partition, offset | A topic is a named Kafka stream. This topic has three partitions in one broker. Each partition has its own numbered positions, called offsets. Order is guaranteed within a partition. Connect from Docker at `kafka:9092` or from the host at `localhost:19092` with the default ports. |
| Checkpoint | Spark saves its progress in `/data/checkpoints/project-v1`, backed by the `spark_checkpoints` Docker volume. With a saved checkpoint Spark resumes there. A first run starts at the earliest available Kafka offset. |
| Source date, event time, send time, storage time | Source date is the Sydney day from the CSV. Event time is the original reading timestamp in UTC. `sent_at` is when replay sends it now. `stored_at` is when PostgreSQL stores it. The delay uses the last two. |
| Missing reading vs. rejected message | A correctly marked blank demand can arrive with a null value and still count as received. A malformed message or a message with an unknown station goes to `rejected_events`. A Sydney clock-change slot with no unique timestamp is skipped before sending. |
| Daily forecast | PostgreSQL compares the daily model forecast with the stored actual for the Grafana alert. |
| Target rate vs. measured rate | `--rate` sets the target send pace. Forecast work, Kafka buffering, Spark batches, and database writes affect the observed storage rate. |

## Live demo

Start Docker Desktop and run these from the repository root before the presentation. If you already finished both steps for the current data, use the existing artifacts.

```sh
uv run --locked python scripts/gridstress prepare
uv run --locked python scripts/gridstress batch
```

1. **Show the Kafka topic.** Run the command below and point out the topic name and its three partitions. `--bootstrap-server` selects the broker inside the Docker network.

   ```sh
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
     --bootstrap-server kafka:9092 --describe --topic gridstress.demand.v1
   ```

2. **Start the March replay.** Open the Sydney dashboard in the March 2025 Sydney time range. Run the command and point out the replay ID. `--end` is the inclusive final Sydney source date, either March 31 or April 29, 2025. All replays start March 1. `--rate` accepts a positive finite number and defaults to 100. Sending March at 30 takes about five minutes at the target pace, plus forecast and processing time. Use 100 for a shorter demo. [GridStress Sydney](http://localhost:3000/d/gridstress-sydney)

   ```sh
   uv run --locked python scripts/gridstress replay --end 2025-03-31 --rate 30
   ```

3. **Show progress.** In Grafana, use **Predicted demand using recorded weather (MW)** and **Replay coverage by Sydney source day**. Forecasts are committed first, but the dashboard refresh may show both lines together. In a second terminal, run the read-only query below at two points during the replay. It shows the latest run and separate forecast and actual counts. The counts may update in steps because forecasts are written by day and actuals are written in Spark batches.

   ```sh
   docker compose exec -T postgres psql -U gridstress -d gridstress -c '
   SELECT (SELECT max(id) FROM replay_runs) AS replay_id,
          (SELECT count(*) FROM current_forecast) AS forecast_slots,
          (SELECT count(*) FROM current_replay_readings) AS stored_readings;'
   ```

   Use [Spark UI → Structured Streaming](http://localhost:4040) for batch progress if it opens from your host. You can also follow the stream logs with `docker compose logs -f spark`. Ctrl+C stops following the logs.

4. **Show completion and hand over.** Kafka's acknowledgment marks the end of sending. Once the dashboard's `missing` column reaches zero for all three stations, show the latest run's PostgreSQL count alongside the dashboard. A completed March replay should have **8,928 readings**.

## Questions you should be ready to answer

- **Why use Kafka here?** Historical readings arrive as a stream that Spark can process continuously. Kafka buffers the messages when Spark is slower than the sender. Offsets and Spark's checkpoint let the consumer track its progress.
- **Why are there two Compose files?** The base file defines the services and runs the synthetic Spark job by default. The project override changes the Spark service command to the Sydney stream. The replay wrapper applies the override before starting the producer.
- **What does the Kafka acknowledgment prove?** The broker accepted the producer's messages. For delivery to PostgreSQL, show the latest replay's stored count and Grafana coverage.
- **How do you know the forecast was available first?** In the replay loop, the PostgreSQL forecast write completes before the generator yields that day's first message to the Kafka producer.
- **Will a second replay create duplicate readings?** Each replay gets another run ID. The readings table has one row per station and event time. The write rule lets newer replays replace those rows, and current views only show rows for the latest run.
- **Can you claim exactly-once delivery across the whole pipeline?** The system has a producer retry safeguard, Spark checkpoints, and database writes designed to handle duplicates. These mechanisms do not form one transaction across Kafka, Spark, and PostgreSQL.
- **What would you check if nothing appears?** Confirm `prepare` and `batch` completed and the Sydney topic exists. Check `docker compose ps`, the Spark logs, and the latest run ID. Then check Grafana's time range and the PostgreSQL counts to see where progress stopped.
- **Where would you look if throughput dropped?** Compare target rate, batch progress, outstanding readings, observed rate, and send-to-storage delay. This setup uses one broker, one Spark container with two local threads, and database writes from the Spark driver. The measurements show which stage to investigate first.

Before presenting, rehearse explaining the two paths from replay, tracing one actual reading without looking at the code, and showing the difference between broker acknowledgment and final storage.
