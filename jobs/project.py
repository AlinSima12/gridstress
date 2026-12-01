"""Build the historical baseline, replay cleaned readings or score Kafka batches."""

import argparse
import hashlib
import json
import math
import time
from datetime import datetime, timezone
from functools import reduce
from itertools import chain

import forecast
import psycopg2
from prepare import LAKE, STATIONS
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from send_kafka import send

KEYS = ["substation_id", "hour", "weekend", "season", "band"]
EVENT = "substation_id string, source_date string, label string, event_time timestamp, load_mw double, quality string"
FIELDS = [
    "substation_id",
    "event_time",
    "source_date",
    "load_mw",
    "temperature",
    "humidity",
    "expected",
    "delta",
    "threshold",
    "alert",
    "status",
    "version",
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


def features(df, hourly):
    local = F.from_utc_timestamp("event_time", "Australia/Sydney")
    return (
        df.withColumn("weather_hour", F.date_trunc("hour", "event_time"))
        .join(F.broadcast(hourly), "weather_hour", "left")
        .withColumn("hour", F.hour(local))
        .withColumn("weekend", F.dayofweek(local).isin(1, 7))
        .withColumn("season", (F.month(local) % 12 / 3).cast("int"))
        .withColumn("band", F.floor(F.col("temperature") / 5))
    )


def predict(df, groups):
    for n in range(5, 1, -1):
        keys = KEYS[:n]
        lookup = groups.where(F.col("depth") == n).select(
            *keys, F.col("median").alias(f"m{n}")
        )
        df = df.join(F.broadcast(lookup), keys, "left")
    return df.withColumn(
        "expected", F.coalesce(*[f"m{n}" for n in range(5, 1, -1)])
    ).withColumn("delta", F.col("load_mw") - F.col("expected"))


def eligible():
    return (
        (F.col("quality") == "ok")
        & F.col("temperature").isNotNull()
        & F.col("humidity").isNotNull()
    )


def score(df, groups, limits, version):
    df = predict(df, groups).join(F.broadcast(limits), "substation_id", "left")
    status = (
        F.when(F.col("quality") != "ok", F.col("quality"))
        .when(~eligible(), "missing_weather")
        .when(F.col("expected").isNull(), "insufficient_history")
        .when(F.col("threshold").isNull(), "missing_threshold")
        .otherwise("ok")
    )
    return (
        df.withColumn("status", status)
        .withColumn("version", F.lit(version))
        .withColumn(
            "alert", (F.col("status") == "ok") & (F.abs("delta") > F.col("threshold"))
        )
    )


def store(df, table):
    cols = FIELDS + (["sent_at", "run_id"] if table == "readings" else [])
    sql = (
        f"INSERT INTO {table} ({','.join(cols)}) VALUES %s ON CONFLICT (substation_id,event_time) "
        "DO UPDATE SET "
        + ",".join(f"{c}=excluded.{c}" for c in cols[2:])
        + (
            ",stored_at=clock_timestamp() WHERE (coalesce(excluded.run_id,0),excluded.sent_at) > (coalesce(readings.run_id,0),readings.sent_at)"
            " OR (readings.run_id IS NOT NULL AND NOT EXISTS "
            "(SELECT 1 FROM replay_runs WHERE id=readings.run_id))"
            if table == "readings"
            else ""
        )
    )
    database(sql, df.select(*cols).toLocalIterator())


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
    df = features(clean, weather(spark)).cache()
    model_version = forecast.train(df)
    training = df.where("source_date < '2025-02-01'").where(eligible())
    groups = []
    for n in range(2, 6):
        groups.append(
            training.groupBy(*KEYS[:n])
            .agg(
                F.median("load_mw").alias("median"),
                F.countDistinct("source_date").alias("days"),
            )
            .where("days >= 5")
            .withColumn("depth", F.lit(n))
        )
    groups = reduce(
        lambda a, b: a.unionByName(b, allowMissingColumns=True), groups
    ).cache()
    feb = predict(df.where("source_date like '2025-02-%'").where(eligible()), groups)
    limits = feb.groupBy("substation_id").agg(
        F.percentile(F.abs("delta"), 0.99).alias("threshold")
    )
    snapshot = {
        "groups": sorted(groups.toJSON().collect()),
        "limits": sorted(limits.toJSON().collect()),
    }
    payload = json.dumps(snapshot, sort_keys=True)
    version = hashlib.sha256(payload.encode()).hexdigest()
    database(
        "INSERT INTO baselines VALUES %s ON CONFLICT DO NOTHING", [(version, payload)]
    )
    store(score(df.where("event_time is not null"), groups, limits, version), "history")
    tmp = LAKE / "baseline.tmp"
    tmp.write_text(version)
    tmp.replace(LAKE / "baseline.version")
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
    version = (LAKE / "baseline.version").read_text()
    with psycopg2.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT snapshot FROM baselines WHERE version=%s", (version,))
        snapshot = cur.fetchone()[0]

    def lookup(name, schema):
        return spark.createDataFrame([json.loads(v) for v in snapshot[name]], schema)

    groups = lookup(
        "groups",
        "substation_id string,hour int,weekend boolean,season int,band long,depth int,median double,days long",
    )
    limits = lookup("limits", "substation_id string,threshold double")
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
                F.col("run_id").isNotNull() & ~F.col("run_id").isin(registered),
                "Unknown replay ID",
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
            F.desc_nulls_last("run_id"), F.desc("sent_at"), F.desc("offset")
        )
        valid = (
            checked.where("reason is null")
            .withColumn("row_num", F.row_number().over(order))
            .where("row_num=1")
        )
        store(
            score(
                features(valid, hourly),
                groups,
                limits,
                version,
            ),
            "readings",
        )

    (
        events.writeStream.foreachBatch(write)
        .option("checkpointLocation", "/data/checkpoints/project-v1")
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()
