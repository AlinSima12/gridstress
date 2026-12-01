# GridStress Sydney technical report

## Problem and scope

A high reading can be typical for one substation and unusual for another. GridStress estimates typical demand at City Central, City North and City South, then flags large differences for review. Electricity demand is measured in megawatts. The results cover these three substations and one Sydney weather reference point.

## Data and architecture

Ausgrid supplied 364 days of quarter-hour readings for each station, from 1 May 2024 through 29 April 2025. The three files contain 104,832 source cells, including 2,838 blanks. Each cell retains its source date and time label. The importer set aside 24 cells whose local time could not be mapped to a unique UTC instant during daylight-saving changes. The raw weather response contains hourly temperature and relative humidity from Open-Meteo.

A local volume retains the raw inputs and cleaned Parquet history. Spark calculates baseline groups in batch. During replay, Kafka separates the paced producer from the Spark consumer and retains outstanding messages across a restart. PostgreSQL provides indexed results at one row per station and reading time. Grafana queries these results with a read-only account. The [architecture diagram and deployment guide](../README.md) describe the connections and commands.

## Analysis

City Central averaged **44.91 MW** across 10,345 valid readings from 15°C to below 20°C. It averaged **52.19 MW** across 10,971 readings from 20°C to below 25°C and **64.02 MW** across 2,554 readings from 25°C to below 30°C. The warmer bands coincided with higher average demand. These averages also include differences in hour, season and weekday usage.

The median benchmark uses historical demand in groups with at least five distinct dates. Grafana flags differences from the daily AI forecast using each station’s February threshold. At 08:45 Sydney time on 14 March 2025, City Central recorded **82.273 MW** against an AI forecast of **60.294 MW**. The **21.979 MW** difference exceeded its **20.456 MW** threshold. This reading warrants review. Capacity and network switching records would be needed to diagnose equipment stress.

## Verification

The synthetic nine-reading test passed before and after a Spark restart. The source-accounting check passed. Six Spark fixtures covered normal load, high and low alerts, sparse history, missing weather and invalid load. A real March–April replay targeted 500 readings per second. Spark was restarted during that replay. PostgreSQL finished with **17,268 unique station/time results**. They agreed with batch scoring, and all had matching weather. The observed end-to-end rate was **387.73 readings per second** and mean send-to-storage delay was **2.97 seconds**. These measurements include the restart and apply to this local run.

For a same-period comparison, we replayed the 8,928 March readings twice. At a target of 100 readings per second, the measured rate was 88.05 per second and mean delay was 2.54 seconds. At a target of 500, the measured rate was 369.64 per second and mean delay was 2.44 seconds. The backlog drained in both runs and the same keys and scores remained. Docker reported 18 CPUs and 8,319,213,568 bytes of total memory. Spark ran with two local worker threads and a 2 GB container limit.

A follow-up recovery test tagged each replay with its own ID. With Spark stopped, the previous run’s 17,268 rows could not pass the new run’s check. Grafana showed all three stations with zero arrivals. After restart, Spark stored both rejected test messages and processed the valid reading that followed. The second run matched all 17,268 expected keys and scores. The coverage panel accounted for 17,280 source slots, including 12 unclear clock-change slots and 74 received readings with missing demand.

## Limits and reproducibility

The prototype uses one Kafka broker, Spark local mode with two worker threads, and one PostgreSQL writer. Higher volumes would first require measuring backlog, then scaling the limiting component. Raw inputs, versioned baseline snapshots and fixed date splits support reproduction. The team should record individual contributions and present the live run themselves. ChatGPT assisted with design, implementation, tests, documentation and presentation content.
