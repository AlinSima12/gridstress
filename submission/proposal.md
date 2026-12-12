# GridStress Sydney project proposal

GridStress helps an analyst identify unusual electricity demand at three Sydney substations. Comparing each reading with the station’s historical demand under similar conditions makes the result easier to investigate than a single fixed MW limit. Replaying recorded readings lets the team test continuous processing and recovery with known inputs.

The two sources are Ausgrid quarter-hour demand CSVs and hourly historical temperature and humidity from Open-Meteo. The architecture diagram traces both inputs through persistent storage and Spark to PostgreSQL and Grafana. The first demonstration will show March 2025. The full evaluation uses March through 29 April. [Architecture diagram](../ARCHITECTURE.md#data-pipeline)

## Team responsibilities

GridStress Sydney is a five-member project. The five areas are data preparation, Spark batch and the median benchmark, forecasting, Kafka replay and Spark streaming, and PostgreSQL results and Grafana. Record each member's name and actual contribution before submission. Each member should demonstrate their contribution and explain the full data path. [Team roles and presentation guide](team-roles.md)
