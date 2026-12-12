# Map data pipeline architecture

> i want you to take a look at the code, technologies and architecture and give me a summary with a diagram of the datapipeline, the diagram should help me understand each technology for what it is used, what it does, what it gets and what it outputs, focus on the big steps and very important on the technologies

<details><summary>1 previous message</summary>

> I’ll trace the pipeline through the code and configuration, then build a diagram that shows what each major technology receives, does, and outputs. I’ll use the visualize skill to make the flow easier to explore.
</details>

GridStress Sydney forecasts **15-minute electricity demand** for City Central, City North, and City South. It then replays recorded meter readings and flags readings that differ sharply from the forecast.

The key handoff is that **each day’s forecast goes straight to PostgreSQL before the first meter reading for that day goes to Kafka**. PostgreSQL matches the two when the readings arrive. Grafana displays the result. [Replay code](./jobs/project.py:190) · [Comparison SQL](./docker/postgres/project.sql:39)

## Data pipeline

```mermaid
flowchart TD
    ausgrid["Ausgrid CSVs<br/>15-minute meter readings"] --> prep
    meteo["Open-Meteo API<br/>Hourly temperature and humidity"] --> prep
    prep["Python preparation<br/>Validate readings and convert times to UTC"]
    prep -->|"JSON lines and cached weather"| batch
    batch["PySpark batch + Spark MLlib<br/>Train the model and build the median benchmark"]
    batch -->|"Clean readings and versioned model"| lake[("Local Docker volume<br/>Parquet readings, weather and model files")]
    lake -->|"Readings, weather, model and thresholds"| replay
    replay["Python replay + Spark MLlib<br/>Forecast each day and pace its readings"]
    replay -->|"1. Write daily forecasts"| db[("PostgreSQL<br/>Store and match forecasts and actuals")]
    replay -->|"2. Send meter readings as JSON"| kafka["Apache Kafka<br/>Buffer readings"]
    kafka -->|"Events with saved positions"| stream["Spark Structured Streaming<br/>Validate, join weather and score the benchmark"]
    stream -->|"Processed readings and rejected events"| db
    batch -->|"History and median benchmark"| db
    db -->|"Forecasts, actuals, alerts and coverage"| dashboard["Grafana<br/>Sydney dashboard"]
```

## What each technology does

| Technology | What it gets | What it does | What it outputs |
|---|---|---|---|
| **Python preparation** | Three Ausgrid CSV files and hourly weather from Open-Meteo | Turns each 15-minute CSV cell into a record, converts Sydney timestamps to UTC, and marks missing values or unclear clock-change times. | One JSON record per line, plus copies of the raw CSVs and cached weather. [Preparation code](./jobs/prepare.py:33) |
| **PySpark batch + Spark MLlib** | Prepared readings and hourly weather | Joins demand with weather. Trains a gradient-boosted tree model, which combines several decision trees, and builds a historical median benchmark. Training uses May 2024 through January 2025. February errors set each station’s alert threshold at the 99th percentile. | Clean Parquet files, a saved model and thresholds, and historical scores and coverage counts in PostgreSQL. [Batch code](./jobs/project.py:124) · [Model code](./jobs/forecast.py:27) |
| **Parquet + Docker volume** | Cleaned readings from Spark, alongside raw weather and saved model files | Stores readings in Parquet, a file format that organizes data by column. The Docker volume keeps the files available across container restarts. | Reusable readings, weather and model files loaded by the jobs. [Parquet write](./jobs/project.py:124) · [Volume configuration](./compose.yaml:105) |
| **Python replay + Spark MLlib** | The saved model, station and calendar details, recorded weather, and historical readings | Uses recorded weather as if it were known ahead of time. Predicts each day’s demand, writes the forecast, then sends the day’s readings at a controlled rate. | Forecast rows in PostgreSQL and JSON meter events in Kafka. [Daily prediction code](./jobs/forecast.py:59) · [Replay code](./jobs/project.py:190) |
| **Apache Kafka** | JSON meter events from the Python sender | Buffers events so the sender and Spark can work at different speeds. Gives each event an offset, its position in the stream. | A stream of readings on `gridstress.demand.v1`. [Kafka sender](./jobs/send_kafka.py:10) · [Topic setup](./scripts/gridstress:38) |
| **Spark Structured Streaming** | Kafka events, hourly weather, and the saved median benchmark | Processes events in small batches, validates and deduplicates readings, adds weather, and scores them against the median. Saves its position so it can resume after a restart. | Processed readings, rejected messages with reasons, and a saved checkpoint. [Streaming code](./jobs/project.py:235) |
| **PostgreSQL** | Forecasts, processed readings, history, and expected reading counts | Matches forecasts and actuals by replay ID, station, and timestamp. Flags a reading when the gap exceeds the station’s threshold in either direction. | SQL views with forecast comparisons, alerts, and coverage. [Database views](./docker/postgres/project.sql:22) |
| **Grafana** | Read-only PostgreSQL query results | Displays forecasts and actuals, unusual readings, temperature, and gaps in coverage. | The Sydney dashboard. [Dashboard queries](./docker/grafana/dashboards/sydney.json:45) |

**Docker Compose** runs the stack locally. The `gridstress` command starts the services and runs `prepare`, `batch`, `replay`, and `check`. The final check compares the stored replay against the batch results and reports forecast accuracy against the median benchmark. [Command runner](./scripts/gridstress:19) · [Replay checks](./jobs/check_results.py:43)

The source preparation test passed. I skipped a full Docker replay.
An alert flags unusual demand. Diagnosing equipment stress requires capacity and network-switching data. [Project report](./submission/report.md:13)

> can my app be divided into pieces the same way as in the image i uploaded?
>
> User context
>
> Images:
> - `/var/folders/48/zmg9nr4n4sx5x8qqjgylht100000gp/T/codex-clipboard-ec5a9afb-28bc-41ce-92d4-7fa0dc5162bb.png`

Yes. **GridStress fits the six boxes in your image.** Data processing is the shared piece. Spark does engineering work when it cleans and joins data, and analytics work when it trains the forecast model.

```mermaid
flowchart LR
    subgraph eng["Data engineering"]
        direction LR
        A["Data producers<br/>Ausgrid + Open-Meteo"]
        B["Data sources<br/>CSV + JSON"]
        C["Collection and ingestion<br/>Python + Kafka"]
        D["Storage and management<br/>Docker volumes + PostgreSQL"]
        A --- B --- C --- D
    end
    E["Data processing<br/>Spark<br/>Engineering + analytics"]
    F["Data analytics<br/>PostgreSQL views + Grafana"]
    D --- E --- F
```

| Box in your image | What it means in GridStress |
|---|---|
| **Data producers** | **Ausgrid** supplies measured electricity demand from three Sydney substations. **Open-Meteo** provides historical weather for one Sydney reference point. |
| **Data sources** | Three **CSV files** contain 15-minute meter readings. The **Open-Meteo API** provides hourly temperature and humidity as JSON. |
| **Collection and ingestion** | **Python** reads the CSVs, fetches or reuses the weather data, and prepares one record per meter slot. During replay, Python sends the recorded readings to **Kafka**, which buffers them for Spark. |
| **Storage and management** | **Docker volumes** keep raw files, cleaned **Parquet** files, model files, and stream progress. **PostgreSQL** stores forecasts, actual readings, and historical results. |
| **Data processing** | **Spark** joins readings with weather and processes incoming Kafka events. **Spark MLlib** trains the model and produces a forecast for each replay day. |
| **Data analytics** | **PostgreSQL views** compare forecasts with actual readings and flag large differences. **Grafana** displays those comparisons, alerts, and coverage gaps. |

The boxes group responsibilities. In the actual data flow, **Spark reads from Kafka and writes back to PostgreSQL**. The forecast takes a direct path to PostgreSQL before that day’s meter readings enter Kafka. [Pipeline code](./jobs/project.py:190) · [Comparison views](./docker/postgres/project.sql:39)

I mapped the stages from the code and skipped a live replay.

> can you make a diagram for my app in the same style as the image, with the six boxes and the overlap, showing the technologies and what goes in and out of each step?

<details><summary>1 previous message</summary>

> I’ll make a six-box diagram with the same overlapping Data engineering and Data analytics areas. Each box will show the technology, what it receives, and what it produces.
</details>

Here’s the six-box GridStress diagram. **Data processing** sits in the overlap between data engineering and data analytics. Each box names the technology, what it does, and what goes in and out.

![GridStress Sydney data pipeline with six boxes and overlapping engineering and analytics areas](./output/gridstress-data-pipeline.png)

[Open the full-resolution diagram](./output/gridstress-data-pipeline.png)

I left out the separate synthetic connection test so the diagram focuses on the Sydney pipeline.
