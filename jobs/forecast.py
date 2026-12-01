"""Train on past demand and issue one Sydney source day's forecasts at a time."""

import json
from uuid import uuid4

from prepare import LAKE, STATIONS, utc_time
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressionModel, GBTRegressor
from pyspark.sql import functions as F


def inputs(frame):
    local = F.from_utc_timestamp("event_time", "Australia/Sydney")
    frame = (
        frame.withColumn("quarter", F.hour(local) * 4 + F.minute(local) / 15)
        .withColumn("weekday", F.dayofweek(local))
        .withColumn("month", F.month(local))
    )
    columns = ["quarter", "weekday", "month", "temperature", "humidity"]
    for index, station in enumerate(STATIONS):
        name = f"station_{index}"
        frame = frame.withColumn(name, (F.col("substation_id") == station).cast("double"))
        columns.append(name)
    return VectorAssembler(inputCols=columns, outputCol="features").transform(frame)


def train(frame):
    usable = frame.where(
        "quality = 'ok' AND event_time IS NOT NULL AND "
        "temperature IS NOT NULL AND humidity IS NOT NULL"
    )
    features = inputs(usable.where("source_date < '2025-03-01'"))
    model = GBTRegressor(labelCol="load_mw", seed=42).fit(
        features.where("source_date < '2025-02-01'")
    )
    feb = model.transform(features.where("source_date >= '2025-02-01'"))
    error = F.abs(F.col("load_mw") - F.col("prediction"))
    limits = dict(feb.groupBy("substation_id").agg(F.percentile(error, 0.99)).collect())
    if set(limits) != set(STATIONS):
        raise ValueError("February calibration needs valid readings for all stations")
    version = uuid4().hex
    folder = LAKE / "models" / version
    model.save(str(folder / "model"))
    (folder / "thresholds.json").write_text(json.dumps(limits))
    return version


def load():
    version_file = LAKE / "forecast.version"
    if not version_file.exists():
        raise ValueError("Forecast model missing. Run the batch command first.")
    version = version_file.read_text().strip()
    folder = LAKE / "models" / version
    model = GBTRegressionModel.load(str(folder / "model"))
    thresholds = json.loads((folder / "thresholds.json").read_text())
    return version, model, thresholds


def slots(day):
    for minute in range(15, 1441, 15):
        stamp = utc_time(day, f"{minute // 60:02}:{minute % 60:02}")
        if stamp is not None:
            for station in STATIONS:
                yield station, stamp


def day_predictions(spark, model, weather, day):
    calendar = spark.createDataFrame(list(slots(day)), "substation_id string, stamp string")
    times = calendar.selectExpr("substation_id", "cast(stamp as timestamp) as event_time")
    timed = times.withColumn("weather_hour", F.date_trunc("hour", "event_time"))
    frame = timed.join(F.broadcast(weather), "weather_hour", "left")
    valid = frame.na.drop(subset=["temperature", "humidity"])
    predicted = model.transform(inputs(valid)).select("substation_id", "event_time", "prediction")
    return times.join(predicted, ["substation_id", "event_time"], "left").collect()
