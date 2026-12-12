# GridStress Sydney team roles and presentation guide

GridStress Sydney is a five-member project. The team built a pipeline that replays 15-minute electricity demand from three Sydney substations and flags readings that differ sharply from a weather-based forecast.

Use the split below to assign one lead per area and a partner for the handoff. Replace each name placeholder before submission. Record what each person actually contributed, with a file, analysis, or demo result they can explain.

## Work split

| Member | Leads | Shares with | Shows in the demo |
| --- | --- | --- | --- |
| 1 · [Name] | Data sources, Python preparation, and data quality | Member 2 on prepared data and the weather join | An Ausgrid CSV, one normalized reading, and a weather record |
| 2 · [Name] | Spark batch, cleaned Parquet, historical analysis, and median benchmark | Member 1 on input quality and Member 3 on benchmark comparison | The historical demand-by-temperature panel and an example median group |
| 3 · [Name] | Demand forecast model, alert thresholds, and daily predictions | Member 2 on model evaluation and Member 4 on forecast timing | The training split and one forecast matched to its actual reading |
| 4 · [Name] | Docker Compose setup, Kafka replay, and Spark streaming | Member 3 on daily forecast delivery and Member 5 on stored readings | The replay command, the Kafka acknowledgment, and Spark processing progress |
| 5 · [Name] | PostgreSQL results, Grafana dashboard, and replay verification | Member 4 on stream coverage and Member 3 on alert interpretation | The forecast and actual plot, coverage table, and `check` output |

Everyone reviews the final report and slides. Each person presents their own work and can explain where their inputs came from and who uses their outputs.

## What all five members should know

1. **The problem.** A reading that is normal for one substation may be unusual for another. GridStress compares actual demand in megawatts (MW) with a station-specific forecast. An alert is a reason to investigate. Diagnosing equipment stress requires capacity and network-switching data.
2. **The data path.** Python prepares Ausgrid CSVs and Open-Meteo weather. Spark writes cleaned Parquet, trains the model, and builds the median benchmark. During replay, forecasts go straight to PostgreSQL before the day's actual readings go through Kafka and Spark. Grafana reads the results from PostgreSQL.
3. **The date split.** May 2024 through January 2025 trains the model and builds the median benchmark. February 2025 sets the alert thresholds. March through April 29 is the replay evaluation period. The default demo uses March.
4. **The evaluation limit.** Replay uses recorded hourly weather as if it were available in advance. The model's reported error applies to this replay setup. A real weather forecast could change the results.
5. **How to prove the run finished.** Kafka acknowledges delivery to the broker. Spark can still be writing to PostgreSQL. Run `check` with the same end date as replay. It checks the latest run against batch history, checks its forecast slots, and prints coverage, rate, delay, and forecast error.

## Member 1 · Data sources and preparation

**Understand.** The inputs are three Ausgrid CSVs with 96 quarter-hour demand slots per station per day and one hourly Open-Meteo series with temperature and humidity. Python keeps the Sydney source date and slot label, converts clear timestamps to UTC, and records missing or invalid values. Know where to find `raw/`, `raw/weather.json`, and `cells.jsonl`. [Preparation code](../jobs/prepare.py) · [Data lake guide](../README.md#inspect-the-data-lake)

- **What happens to blank demand values?** Preparation keeps the slot and records the demand as missing, which lets coverage distinguish a missing value from a message that has yet to arrive.
- **Why keep the source date after converting to UTC?** Replay and coverage use Sydney source days. The source's `24:00` slot belongs to that source day and maps to the next local midnight.
- **Why do some slots stay out of replay?** A clock change can make a local time occur twice or never occur. Those slots stay in the cleaned data for review, with no unique timestamp to send.

## Member 2 · Spark batch and median benchmark

**Understand.** Spark writes cleaned Parquet, joins readings to weather by UTC hour, and uses Sydney local time to build the historical comparison groups. Know how to find batch scores in `history`, the model-independent median in `baselines`, and the temperature-band summary in Grafana. [Batch and scoring code](../jobs/project.py) · [Historical analysis](report.md#analysis)

- **How does the median benchmark work?** It looks for a group with the same station, hour, weekday or weekend, season, and 5°C temperature band. A group needs at least five distinct source dates. If it is too small, Spark drops grouping details until it finds a usable group, keeping the station and hour.
- **Why keep the median?** It gives the team a simple prediction to compare with the trained model on the replay readings. The batch and stream use the same median scoring rules.
- **What can you say about temperature and demand?** In the report, City Central averaged 44.91 MW at 15°C to below 20°C and 52.19 MW at 20°C to below 25°C. Hour, season, and weekday can also affect the averages, so this shows an association.

## Member 3 · Forecast model and alert thresholds

**Understand.** Spark ML trains a gradient-boosted tree model, which combines decision trees to predict demand. Its inputs are station, Sydney quarter-hour, weekday, month, temperature, and humidity. Know where the saved model and per-station thresholds live and how replay selects a model version. [Forecast code](../jobs/forecast.py) · [Replay code](../jobs/project.py)

- **Why split training, threshold setting, and evaluation?** The model learns from May–January, February errors set the limits, and the later replay measures how it performs on readings it did not train on.
- **When is a reading flagged?** Its absolute error exceeds the station's February 99th-percentile error threshold. In the report, City Central recorded 82.273 MW against 60.294 MW expected. The 21.979 MW difference exceeded its 20.456 MW threshold.
- **What happens when weather is missing?** The forecast slot remains, but there is no prediction for it. The model needs both temperature and humidity, so that slot cannot raise a forecast alert.
- **How do we compare the model and median?** Use mean absolute error, or MAE, which is the average size of the prediction error in MW. Lower is better. On the recorded March–April run, City Central had 4.043 MW for the model and 6.792 MW for the median.

## Member 4 · Replay, Kafka, and Spark streaming

**Understand.** Docker Compose starts the local services. Replay creates a run ID, writes each day's forecast first, and sends that day's recorded readings as JSON to `gridstress.demand.v1`. Kafka buffers the messages. Spark reads them in small batches, validates and scores them, and writes the results to PostgreSQL. [Command runner](../scripts/gridstress) · [Kafka sender](../jobs/send_kafka.py) · [Streaming code](../jobs/project.py)

- **Why put Kafka between replay and Spark?** Kafka lets the sender and Spark work at different speeds. Spark tracks the positions it has processed using a checkpoint.
- **What do the replay parameters mean?** `--end` sets the inclusive last Sydney source date. `--rate` sets the target send rate in readings per second. Forecast calculation and processing time can reduce the measured end-to-end rate.
- **Where do bad messages go?** Spark writes them to PostgreSQL's `rejected_events` table with a reason, partition, and offset. A source reading with a missing demand value can still be a valid message.
- **How can you tell the sender is ahead of Spark?** The sender may report that Kafka accepted every reading while the coverage table still shows outstanding readings. Check the Structured Streaming tab in the [Spark UI](http://localhost:4040) and then run `check`.

## Member 5 · PostgreSQL, Grafana, and verification

**Understand.** PostgreSQL stores forecasts, readings, replay IDs, and source-day counts. Its views supply Grafana with comparisons, alerts, and coverage for the latest replay. Know how to read the main panels and explain the terminal metrics. [Database views](../docker/postgres/project.sql) · [Dashboard queries](../docker/grafana/dashboards/sydney.json) · [Replay verification](../jobs/check_results.py)

- **How are a forecast and actual reading matched?** By replay ID, station, and timestamp. Grafana uses the current replay views so readings left over from an older run do not fill gaps in the new run.
- **How do you explain the coverage table?** Expected slots come from the source. It also shows unclear clock-change times, arrivals, outstanding messages, and arrived readings with missing or invalid demand.
- **What do rate and delay measure?** The measured rate divides stored readings by the time from the first send to the last storage write. Mean delay averages the time from sending each reading to storing it.
- **Where would you investigate an apparent alert?** Start with **Unusual demand**. Show the actual, expected, and difference, then use the stored threshold and coverage to explain the result. Capacity and switching data would be needed to diagnose the cause.

## Live presentation order

Run `prepare` and `batch` before the presentation. Member 1 introduces the inputs. Member 2 shows the saved history and benchmark. Member 3 explains the model and what makes a reading unusual. Member 4 starts the replay and shows a forecast appearing before its readings. Member 5 opens the alerts and coverage panels and reads the verification output after Spark finishes.

```sh
uv run --locked python scripts/gridstress prepare
uv run --locked python scripts/gridstress batch
uv run --locked python scripts/gridstress replay --end 2025-03-31 --rate 100
uv run --locked python scripts/gridstress check 2025-03-31
```

Keep the dashboard in the Sydney time zone and use the March 2025 time range. If a live replay is still processing near the end of the presentation, show the current coverage and use the report for the completed run's numbers. [Sydney dashboard](http://localhost:3000/d/gridstress-sydney) · [Run instructions](../README.md#run-the-sydney-pipeline) · [Measured results](report.md#verification)
