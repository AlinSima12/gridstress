# GridStress Sydney architecture

## Overview

GridStress Sydney forecasts **15-minute electricity demand** for City Central, City North, and City South. It then replays recorded meter readings and flags readings that differ sharply from the forecast.

Replay writes **each day’s forecast directly to PostgreSQL before sending the day’s first meter reading to Kafka**. Spark reads the actuals from Kafka and writes them to PostgreSQL. PostgreSQL matches forecasts and actuals for Grafana. [Replay code](./jobs/project.py#L109) · [Forecast comparison](./docker/postgres/project.sql#L43)

## Data pipeline

```mermaid
flowchart TD
    ausgrid["Ausgrid CSVs<br/>15-minute meter readings"] --> prep
    meteo["Open-Meteo API<br/>Hourly temperature and humidity"] --> prep
    prep["Python preparation<br/>Validate readings and convert times to UTC"]
    prep -->|"JSON lines and cached weather"| batch
    batch["PySpark batch + Spark MLlib<br/>Train the forecast model"]
    batch -->|"Clean readings and versioned model"| lake[("Local Docker volume<br/>Parquet readings, weather and model files")]
    lake -->|"Readings, weather, model and thresholds"| replay
    replay["Python replay + Spark MLlib<br/>Forecast each day and pace its readings"]
    replay -->|"1. Write daily forecasts"| db[("PostgreSQL<br/>Store and match forecasts and actuals")]
    replay -->|"2. Send meter readings as JSON"| kafka["Apache Kafka<br/>Buffer readings"]
    kafka -->|"Events with partition and offset"| stream["Spark Structured Streaming<br/>Validate readings and join weather"]
    lake -->|"Cached weather"| stream
    stream -->|"Processed readings and rejected events"| db
    batch -->|"Historical readings"| db
    db -->|"Forecasts, actuals, alerts and coverage"| dashboard["Grafana<br/>Sydney dashboard"]
```

## Components and responsibilities

| Component | Inputs | Responsibility | Outputs |
|---|---|---|---|
| **Python preparation** | Three Ausgrid CSV files and hourly weather from Open-Meteo | Turns each 15-minute CSV cell into a record, converts Sydney timestamps to UTC, and marks missing values or unclear clock-change times. | One JSON record per line, plus copies of the raw CSVs and cached weather. [Preparation code](./jobs/prepare.py#L33) |
| **PySpark batch + Spark MLlib** | Prepared readings and hourly weather | Joins demand with weather. Trains a gradient-boosted tree model, which combines several decision trees. Training uses May 2024 through January 2025. February errors set each station’s alert threshold at the 99th percentile. | Clean Parquet files, a saved model and thresholds, and historical readings and coverage counts in PostgreSQL. [Batch code](./jobs/project.py#L77) · [Model code](./jobs/forecast.py#L27) |
| **Parquet + Docker volume** | Cleaned readings from Spark, alongside raw weather and saved model files | Stores readings in Parquet, a file format that organizes data by column. The Docker volume keeps the files available across container restarts. | Reusable readings, weather and model files loaded by the jobs. [Parquet write](./jobs/project.py#L77) · [Volume configuration](./compose.yaml#L112) |
| **Python replay + Spark MLlib** | The saved model, station and calendar details, recorded weather, and historical readings | Uses recorded weather as if it were known ahead of time. Predicts each day’s demand, writes the forecast, then sends the day’s readings at a controlled rate. | Forecast rows in PostgreSQL and JSON meter events in Kafka. [Daily prediction code](./jobs/forecast.py#L67) · [Replay code](./jobs/project.py#L109) |
| **Apache Kafka** | JSON meter events from the Python sender | Buffers events so the sender and Spark can work at different speeds. Gives each event an offset, its position within a partition. | A stream of readings on `gridstress.demand.v1`. [Kafka sender](./jobs/send_kafka.py#L10) · [Topic setup](./scripts/gridstress#L35) |
| **Spark Structured Streaming** | Kafka events and hourly weather | Processes events in small batches, validates and deduplicates readings, adds weather, and saves its position. | Processed readings, rejected messages with reasons, and a saved checkpoint. [Streaming code](./jobs/project.py#L157) |
| **PostgreSQL** | Forecasts, processed readings, history, and expected reading counts | Matches forecasts and actuals by replay ID, station, and timestamp. Flags a reading when the gap exceeds the station’s threshold in either direction. | SQL views with forecast comparisons, alerts, and coverage. [Database views](./docker/postgres/project.sql#L23) |
| **Grafana** | Read-only PostgreSQL query results | Displays forecasts and actuals, unusual readings, temperature, and gaps in coverage. | The Sydney dashboard. [Dashboard queries](./docker/grafana/dashboards/sydney.json#L45) |

## Data engineering and analytics

The six groups describe responsibilities across the pipeline. **Data processing** spans engineering and analytics. Spark validates readings and joins them with weather. Spark MLlib trains and runs the forecast model.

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

| Area | Role in GridStress |
|---|---|
| **Data producers** | **Ausgrid** supplies measured electricity demand from three Sydney substations. **Open-Meteo** provides historical weather for one Sydney reference point. |
| **Data sources** | Three **CSV files** contain 15-minute meter readings. The **Open-Meteo API** provides hourly temperature and humidity as JSON. |
| **Collection and ingestion** | **Python** reads the CSVs, fetches or reuses the weather data, and prepares one record per meter slot. During replay, Python sends the recorded readings to **Kafka**, which buffers them for Spark. |
| **Storage and management** | **Docker volumes** keep raw files, cleaned **Parquet** files, model files, and stream progress. **PostgreSQL** stores forecasts, actual readings, and historical results. |
| **Data processing** | **Spark** joins readings with weather and processes incoming Kafka events. **Spark MLlib** trains the model and produces a forecast for each replay day. |
| **Data analytics** | **PostgreSQL views** compare forecasts with actual readings and flag large differences. **Grafana** displays those comparisons, alerts, and coverage gaps. |

![GridStress Sydney data pipeline with six boxes and overlapping engineering and analytics areas](./output/gridstress-data-pipeline.png)

[Open the full-resolution diagram](./output/gridstress-data-pipeline.png)

## Local deployment

Docker Compose runs the stack locally. The `gridstress` command starts the services and runs `prepare`, `batch`, and `replay`. Grafana shows how many replay readings have reached PostgreSQL. [Quick start](./README.md#quick-start) · [Command runner](./scripts/gridstress) · [Sydney dashboard](http://localhost:3000/d/gridstress-sydney)

The synthetic connection test runs separately from the Sydney pipeline and uses nine sample readings. [Synthetic connection test](./README.md#run-the-optional-synthetic-connection-test)

## Interpretation limits

The forecasts use recorded weather for one Sydney reference point. An alert flags unusual demand. Diagnosing equipment stress requires capacity and network-switching data. [Project report](./submission/report.md#analysis)
