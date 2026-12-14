"""Train the forecast, replay cleaned readings or store Kafka batches."""

import argparse
import json
import math
import time
from datetime import datetime, timezone
from itertools import chain

import forecast
import psycopg2
from prepare import LAKE, STATIONS
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from send_kafka import send

EVENT = "substation_id string, source_date string, label string, event_time timestamp, load_mw double, quality string"
FIELDS = [
    "substation_id",
    "event_time",
    "source_date",
    "load_mw",
    "temperature",
    "humidity",
    "status",
]
TOPIC = "gridstress.demand.v1"


def database(sql, rows=None):
    with psycopg2.connect() as conn, conn.cursor() as cur:
        if rows is None:
            cur.execute(sql)
        else:
            execute_values(cur, sql, rows, page_size=500)


def weather(spark):
    h = json.loads((LAKE / "raw/weather.json").read_bytes())["hourly"]
    rows = list(
        zip(h["time"], h["temperature_2m"], h["relative_humidity_2m"], strict=True)
    )
    return spark.createDataFrame(
        rows, "stamp string, temperature double, humidity int"
    ).selectExpr("cast(stamp as timestamp) as weather_hour", "temperature", "humidity")


def with_weather(df, hourly):
    return (
        df.withColumn("weather_hour", F.date_trunc("hour", "event_time"))
        .join(F.broadcast(hourly), "weather_hour", "left")
    )


def store(df, table):
    cols = FIELDS + (["sent_at", "run_id"] if table == "readings" else [])
    sql = (
        f"INSERT INTO {table} ({','.join(cols)}) VALUES %s ON CONFLICT (substation_id,event_time) "
        "DO UPDATE SET "
        + ",".join(f"{c}=excluded.{c}" for c in cols[2:])
        + (
            ",stored_at=clock_timestamp() "
            "WHERE (excluded.run_id,excluded.sent_at) > (readings.run_id,readings.sent_at)"
            if table == "readings"
            else ""
        )
    )
    status = (
        F.when(F.col("quality") != "ok", F.col("quality"))
        .when(F.col("temperature").isNull() | F.col("humidity").isNull(), "missing_weather")
        .otherwise("ok")
    )
    database(sql, df.withColumn("status", status).select(*cols).toLocalIterator())


def batch(spark):
    clean = spark.read.schema(EVENT).json(str(LAKE / "cells.jsonl"))
    clean.write.mode("overwrite").parquet(str(LAKE / "clean"))
    daily = clean.groupBy("substation_id", "source_date").agg(
        F.count("*").alias("expected"),
        F.count_if(F.col("event_time").isNull()).alias("unclear"),
    )
    database(
        "INSERT INTO source_days VALUES %s ON CONFLICT (substation_id,source_date) "
        "DO UPDATE SET expected=excluded.expected, unclear=excluded.unclear",
        daily.toLocalIterator(),
    )
    df = with_weather(clean, weather(spark)).cache()
    model_version = forecast.train(df)
    store(df.where("event_time is not null"), "history")
    tmp = LAKE / "forecast.tmp"
    tmp.write_text(model_version)
    tmp.replace(LAKE / "forecast.version")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=["batch", "stream", "replay"])
    p.add_argument("--end", default="2025-03-31", choices=["2025-03-31", "2025-04-29"])
    p.add_argument("--rate", type=float, default=100)
    a = p.parse_args()
    spark = SparkSession.builder.config(
        "spark.sql.session.timeZone", "UTC"
    ).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    if a.mode == "batch":
        return batch(spark)
    if a.mode == "replay":
        if not math.isfinite(a.rate) or a.rate <= 0:
            p.error("rate must be positive and finite")
        def records():
            clean = LAKE / "clean"
            if not clean.is_dir():
                raise RuntimeError("Prepared replay data is missing. Run prepare and batch.")
            df = spark.read.parquet(str(clean)).where(
                F.col("source_date").between("2025-03-01", a.end)
            )
            rows = (
                df.where("event_time is not null")
                .orderBy("event_time", "substation_id")
                .toJSON()
                .toLocalIterator()
            )
            first = next(rows, None)
            if first is None:
                raise RuntimeError("No prepared readings for the requested replay dates")
            version, model, limits = forecast.load()
            hourly = weather(spark)
            with psycopg2.connect() as conn, conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO replay_runs(end_date,model_version) VALUES (%s,%s) RETURNING id", (a.end, version)
                )
                run_id = cur.fetchone()[0]
            print(f"Replay {run_id} started through {a.end}.", flush=True)
            next_send = time.monotonic()
            published_day = None
            for row in chain((first,), rows):
                time.sleep(max(0, next_send - time.monotonic()))
                event = json.loads(row)
                day = event["source_date"]
                if day != published_day:
                    predictions = forecast.day_predictions(spark, model, hourly, day)
                    database(
                        "INSERT INTO demand_forecasts(run_id,substation_id,event_time,expected,threshold) "
                        "VALUES %s ON CONFLICT DO NOTHING",
                        [(run_id, station, stamp, value, limits[station])
                         for station, stamp, value in predictions],
                    )
                    published_day = day
                event["run_id"] = run_id
                event["sent_at"] = datetime.now(timezone.utc).isoformat()
                next_send = time.monotonic() + 1 / a.rate
                yield json.dumps(event)

        return send(TOPIC, records())
    hourly = weather(spark)
    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 1000)
        .load()
    )
    events = (
        source.select(
            "partition",
            "offset",
            "value",
            F.from_json(
                F.col("value").cast("string"),
                EVENT + ", sent_at timestamp, run_id long, _corrupt_record string",
                {"mode": "PERMISSIVE"},
            ).alias("e"),
        )
        .select("partition", "offset", "value", "e.*")
        .withColumn("source_date", F.expr("try_cast(source_date as date)"))
    )

    def write(frame, batch_id):
        load = F.col("load_mw")
        valid_load = (
            load.isNotNull() & ~F.isnan(load) & (load >= 0) & (load < float("inf"))
        )
        quality = F.col("quality")
        valid_value = ((quality == "ok") & valid_load) | (
            quality.isin("invalid_load", "missing_load") & load.isNull()
        )

        # Replay registration commits before the producer sends any messages.
        with psycopg2.connect() as conn, conn.cursor() as cur:
            cur.execute("SELECT id FROM replay_runs")
            registered = [row[0] for row in cur.fetchall()]

        reason = (
            F.when(F.col("_corrupt_record").isNotNull(), "Malformed event")
            .when(
                ~F.coalesce(F.col("substation_id").isin(*STATIONS), F.lit(False)),
                "Unknown station",
            )
            .when(
                ~F.coalesce(
                    F.expr(
                        "source_date between date '2024-05-01' and date '2025-04-29'"
                    ),
                    F.lit(False),
                ),
                "Invalid source date",
            )
            .when(
                ~F.coalesce(
                    F.year("event_time").between(2024, 2025)
                    & F.year("sent_at").between(1, 9999),
                    F.lit(False),
                ),
                "Invalid timestamp",
            )
            .when(
                ~F.coalesce(F.col("run_id").isin(registered), F.lit(False)),
                "Missing or unknown replay ID",
            )
            .when(~F.coalesce(valid_value, F.lit(False)), "Invalid load or quality")
        )
        checked = frame.withColumn("reason", reason)
        rejected = checked.where("reason is not null").select(
            "partition", "offset", "value", "reason"
        )
        database(
            "INSERT INTO rejected_events VALUES %s ON CONFLICT DO NOTHING",
            rejected.toLocalIterator(),
        )
        order = Window.partitionBy("substation_id", "event_time").orderBy(
            F.desc("run_id"), F.desc("sent_at"), F.desc("offset")
        )
        valid = (
            checked.where("reason is null")
            .withColumn("row_num", F.row_number().over(order))
            .where("row_num=1")
        )
        store(with_weather(valid, hourly), "readings")

    (
        events.writeStream.foreachBatch(write)
        .option("checkpointLocation", "/data/checkpoints/project-v1")
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()
