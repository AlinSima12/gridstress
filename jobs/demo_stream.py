"""Connection test only: synthetic Kafka events -> Parquet and PostgreSQL.

This job intentionally has no weather joins, baseline or anomaly detector yet.
"""

import math
import os
from contextlib import closing
from datetime import timezone
from itertools import islice

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

STATIONS = {
    "City Central 132_11kV",
    "City North 132_11kV",
    "City South 132_11kV",
}
SCHEMA = T.StructType([
    T.StructField("substation_id", T.StringType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("load_mw", T.DoubleType()),
])


def write_batch(batch, batch_id):
    """Replayed batches overwrite the same Parquet path and upsert the same keys."""
    batch.persist()
    try:
        if batch.isEmpty():
            return

        # Fail clearly on bad demo data. Production ingestion will quarantine it.
        invalid = batch.filter(
            F.col("substation_id").isNull()
            | ~F.col("substation_id").isin(list(STATIONS))
            | F.col("event_time").isNull()
            | F.col("load_mw").isNull()
            | F.isnan("load_mw")
            | (F.col("load_mw") < 0)
            | (F.col("load_mw") >= float("inf"))
        )
        if not invalid.isEmpty():
            raise ValueError("Invalid demo event; inspect demo/events.jsonl")

        # The dataset is tiny. Larger sinks should write in parallel or use COPY.
        # Re-running the producer may put the same key in this micro-batch twice.
        # Demo duplicates have identical values; keep one before the SQL upsert.
        unique = batch.dropDuplicates(["substation_id", "event_time"])
        archive = f"/data/lake/demo/batches/batch-{batch_id:020d}"
        unique.write.mode("overwrite").parquet(archive)
        rows = iter(unique.toLocalIterator())
        written = 0
        # Standard PG* environment variables supply the connection settings.
        with closing(psycopg2.connect(connect_timeout=10)) as connection, connection:
            with connection.cursor() as cursor:
                while chunk := list(islice(rows, 500)):
                    values = []
                    for row in chunk:
                        if not math.isfinite(row.load_mw):
                            raise ValueError("Demo load must be finite")
                        values.append((
                            row.substation_id,
                            row.event_time.replace(tzinfo=timezone.utc),
                            row.load_mw,
                            row.ingested_at.replace(tzinfo=timezone.utc),
                        ))
                    # A retry or a second demo run updates existing readings.
                    execute_values(cursor, """
                        INSERT INTO demo_readings
                            (substation_id, event_time, load_mw, ingested_at)
                        VALUES %s
                        ON CONFLICT (substation_id, event_time) DO UPDATE
                        SET load_mw = EXCLUDED.load_mw
                    """, values)
                    written += len(values)
        print(f"Demo batch {batch_id}: wrote {written} events", flush=True)
    finally:
        batch.unpersist()


def main():
    spark = (
        SparkSession.builder.appName("GridStress demo stream")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
        .option("subscribe", os.environ["KAFKA_TOPIC"])
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 1000)
        .load()
    )
    events = (
        source.select(F.from_json(
            F.col("value").cast("string"), SCHEMA, {"mode": "FAILFAST"}
        ).alias("event"))
        .select("event.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("ingested_at", F.current_timestamp())
    )
    query = (
        events.writeStream.foreachBatch(write_batch)
        .option("checkpointLocation", "/data/checkpoints/demo-stream-v1")
        .trigger(processingTime="5 seconds")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
