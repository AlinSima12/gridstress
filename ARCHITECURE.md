# GridStress Sydney data architecture

GridStress forecasts 15-minute electricity demand for three Sydney substations and replays recorded meter readings through Kafka. Each simulated day’s forecast is stored before that day’s readings are sent. The simulation uses recorded hourly weather as the forecast available at the start of the day.

## Sydney pipeline

```mermaid
flowchart TB
    subgraph prep_stage["1. Prepare inputs"]
        direction LR
        ausgrid["Ausgrid demand CSVs"] --> prepare["Python prepare"]
        meteo["Open-Meteo historical weather"] --> prepare
        prepare --> staged["Staged inputs"]
    end

    subgraph train_stage["2. Train and build the benchmark"]
        direction LR
        batch["Spark batch"] --> lake["Prepared data and model in the lake"]
        batch --> history["PostgreSQL history and benchmark"]
    end

    subgraph replay_stage["3. Forecast and replay"]
        direction LR
        replay["Python replay with Spark inference"] --> issued["PostgreSQL replay runs and daily forecasts"]
        replay -->|Meter readings| kafka["Kafka demand topic"]
        kafka --> stream["Spark Structured Streaming"]
        stream <-->|Recovery state| checkpoint["Spark checkpoint"]
        stream --> readings["PostgreSQL readings and rejected events"]
    end

    subgraph results_stage["4. Display and verify results"]
        direction LR
        views["PostgreSQL comparison and coverage views"] --> grafana["Grafana Sydney dashboard"]
        views --> check["Replay verification"]
    end

    prep_stage -->|Demand and weather| train_stage
    train_stage -->|Model and prepared demand| replay_stage
    replay_stage -->|Forecasts and actuals| results_stage
```

Replay writes each day’s forecasts to PostgreSQL before sending its meter readings to Kafka.

### 1. Prepare inputs

| Node | Input | What it does | Output |
| --- | --- | --- | --- |
| Ausgrid demand CSVs | Recorded meter data for City Central, City North, and City South | Supply one source row per station and Sydney date, with demand in MW at 15-minute intervals. | Three CSV files with demand values, blanks, and source time labels. |
| Open-Meteo historical weather | Sydney reference coordinates and the archive date range | Supplies hourly temperature and relative humidity shared by the three stations. | Hourly weather JSON with UTC timestamps. |
| Python prepare | Ausgrid CSV files and either cached or downloaded weather JSON | Validates source dates and columns, expands each demand cell into a record, and converts Sydney time to UTC. Flags missing or invalid demand and daylight-saving times that cannot be assigned a unique timestamp. | Validated inputs staged in the lake. |
| Staged inputs | Validated source files, normalized records, and weather | Retains the raw files and gives Spark typed inputs for training, replay, and streaming. | `/data/lake/raw/` and `/data/lake/cells.jsonl`. |

### 2. Train and build the benchmark

| Node | Input | What it does | Output |
| --- | --- | --- | --- |
| Spark batch | Normalized demand records and hourly weather | Writes prepared Parquet, counts source slots and unclear timestamps, and fits the AI model and the historical median benchmark on May 2024 through January 2025. Uses February errors to set station-specific alert thresholds at the 99th percentile. | Prepared Parquet, model and thresholds, and PostgreSQL benchmark data and source-day counts. |
| Prepared data and model in the lake | Spark batch output | Keeps prepared readings for replay and a versioned gradient-boosted tree model for inference. Version files identify the active model and median benchmark. | `/data/lake/clean`, versioned model and thresholds under `/data/lake/models`, and the active version files. |
| PostgreSQL history and benchmark | Spark batch scores, baseline snapshot, and source-day counts | Stores historical demand and median scores for comparison, plus expected and unclear intervals per station and day. | `history`, `baselines`, and `source_days`. |

### 3. Forecast and replay

| Node | Input | What it does | Output |
| --- | --- | --- | --- |
| Python replay with Spark inference | Prepared Parquet, recorded weather, trained model, and replay end date and send rate | Registers a run and pins its model version. Generates each day’s forecasts using station, Sydney time, calendar, and weather. After storing the forecasts, sends that day’s timestamped readings to Kafka. | One batch of forecast rows per simulated day and a paced stream of JSON readings with run IDs and send timestamps. |
| PostgreSQL replay runs and daily forecasts | Run metadata and forecasts from replay | Associates each run with its end date and model version. Stores forecast demand and alert threshold by run, station, and UTC timestamp. A missing weather input leaves an empty prediction. | `replay_runs` and `demand_forecasts`. |
| Kafka demand topic | JSON meter readings from the replay producer | Buffers readings independently of Spark and acknowledges delivery to the producer. | Replay events on `gridstress.demand.v1` with partition and offset metadata. |
| Spark Structured Streaming | Kafka events, registered run IDs, weather, the median benchmark, and saved offsets | Validates messages, rejects unknown replay IDs, and picks the winning reading for each station and timestamp before writing. Joins valid readings to weather and calculates the median benchmark score. | Processed readings, rejected messages with reasons, and updated checkpoint state. |
| Spark checkpoint | Structured Streaming offsets and batch progress | Persists progress so Spark can resume the demand stream after a restart. | Saved state under `/data/checkpoints/project-v1`. |
| PostgreSQL readings and rejected events | Valid and rejected stream results | Inserts or updates readings by station and timestamp. Records rejected messages separately with their Kafka partition, offset, and rejection reason. | `readings` and `rejected_events`. |

### 4. Display and verify results

| Node | Input | What it does | Output |
| --- | --- | --- | --- |
| PostgreSQL comparison and coverage views | Forecasts, actual readings, run metadata, and source-day counts | Matches forecasts and actuals by run, station, and timestamp. Flags a reading when its absolute difference exceeds the AI threshold. Counts data coverage for the latest replay. | `current_forecast`, `current_replay_readings`, and `daily_coverage`. |
| Grafana Sydney dashboard | Read-only PostgreSQL queries over history and replay results | Shows forecast versus actual demand, differences, unusual readings, temperature, coverage, and combined demand. | Dashboard panels for the selected Sydney date range. |
| Replay verification | Latest replay’s readings and forecast slots, expected end date, and historical batch results | Checks batch and stream agreement, exact forecast slots, and finite forecasts where weather is available. Compares forecast and median accuracy using the same valid readings. | Pass or fail, throughput, delay, weather coverage, and mean absolute error in MW by station. |

## Synthetic connection test

The default Compose setup can run a small synthetic pipeline to check that Kafka, Spark, PostgreSQL, and Grafana are connected.

```mermaid
flowchart TB
    subgraph send_stage["1. Send test readings"]
        direction LR
        fixture["Synthetic JSONL fixture"] --> producer["Python demo producer"]
        producer --> topic["Kafka demo topic"]
    end

    subgraph store_stage["2. Process and store"]
        direction LR
        consumer["Spark demo stream"] <-->|Recovery state| storage["Demo checkpoint and batch archive"]
        consumer --> postgres["PostgreSQL demo readings"]
    end

    subgraph demo_results["3. Display and verify"]
        direction LR
        dashboard["Grafana demo dashboard"]
        verify["Demo verification"]
    end

    send_stage --> store_stage
    store_stage --> demo_results
```

### Send test readings

| Node | Input | What it does | Output |
| --- | --- | --- | --- |
| Synthetic JSONL fixture | Nine example readings defined in `demo/events.jsonl` | Provides a fixed dataset for the connection test. | JSON lines with station, timestamp, and demand. |
| Python demo producer | JSONL fixture | Sends the records and checks that Kafka acknowledges delivery. | Messages on `gridstress.demand.demo.v1`. |
| Kafka demo topic | Synthetic messages | Buffers the messages for Spark. | Demo events with Kafka offsets. |

### Process and store

| Node | Input | What it does | Output |
| --- | --- | --- | --- |
| Spark demo stream | Kafka demo events and saved offsets | Validates readings, removes duplicate station/time keys within each batch, and writes the batch to the lake and PostgreSQL. | Valid readings, Parquet batches, and saved progress. |
| Demo checkpoint and batch archive | Stream progress and validated demo readings | Saves the offset and batch state for recovery and archives each batch as Parquet. | `/data/checkpoints/demo-stream-v1` and `/data/lake/demo/batches/`. |
| PostgreSQL demo readings | Valid synthetic readings | Inserts or updates the station/time keys so repeated runs keep a single row per reading. | `demo_readings`. |

### Display and verify

| Node | Input | What it does | Output |
| --- | --- | --- | --- |
| Grafana demo dashboard | Read-only queries against `demo_readings` | Plots and lists the synthetic readings. | Demo demand chart and readings table. |
| Demo verification | Row count from `demo_readings` | Checks that the table contains nine unique readings. | Pass or fail. |

## Run order

Docker Compose runs Kafka, Spark, PostgreSQL, and Grafana. For the Sydney pipeline, `prepare` applies the database schema and stages the inputs. `batch` trains the model and writes the benchmark. `replay` starts the stream if needed, issues forecasts, and sends readings. `check` verifies the finished replay. See the [README](README.md) for the commands.
