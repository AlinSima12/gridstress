# GridStress Sydney project proposal

GridStress helps an analyst identify unusual electricity demand at three Sydney substations. Comparing each reading with the station’s historical demand under similar conditions makes the result easier to investigate than a single fixed MW limit. Replaying recorded readings lets the team test continuous processing and recovery with known inputs.

The two sources are Ausgrid quarter-hour demand CSVs and hourly historical temperature and humidity from Open-Meteo. The [architecture diagram](../README.md#architecture-and-analytics) traces both inputs through persistent storage and Spark to PostgreSQL and Grafana. The first demonstration will show March 2025. The full evaluation uses March through 29 April.

## Team responsibilities

Record the actual roster before submission. Assign ownership of ingestion and data quality, baseline and analytics, and streaming and dashboard delivery. Share the remaining testing, documentation and presentation work across the team. Each member should demonstrate their contribution and explain the full architecture.
