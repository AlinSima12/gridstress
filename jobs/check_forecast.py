"""Small Spark regression check for training cutoffs and day-ahead inputs."""

import json
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import forecast
from prepare import STATIONS
from pyspark.ml.regression import GBTRegressionModel
from pyspark.sql import SparkSession

spark = SparkSession.builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
assert len(list(forecast.slots("2025-03-01"))) == 288
assert len(list(forecast.slots("2025-04-06"))) == 276
assert list(forecast.slots("2025-03-01"))[-1][1] == "2025-03-01T13:00:00+00:00"

schema = ("substation_id string, source_date string, event_time timestamp, "
          "temperature double, humidity double, quality string, load_mw double")
rows = []
for day in ("2025-01-15", "2025-02-15", "2025-03-15"):
    for hour in range(24):
        for station in STATIONS:
            stamp = datetime.fromisoformat(day) + timedelta(hours=hour)
            rows.append((station, day, stamp, float(hour), 60., "ok", 10. + hour))

# A single weather hour gives the other intervals a known missing-weather result.
weather = spark.createDataFrame([(datetime(2025, 2, 28, 14), 20., 60.)],
                                "weather_hour timestamp, temperature double, humidity double")
with TemporaryDirectory() as folder:
    forecast.LAKE = Path(folder)
    results = []
    for march_change in (0., 1000.):
        fixture = [(*row[:-1], row[-1] + (march_change if row[1] >= "2025-03-01" else 0))
                   for row in rows]
        version = forecast.train(spark.createDataFrame(fixture, schema))
        artifact = Path(folder) / "models" / version
        model = GBTRegressionModel.load(str(artifact / "model"))
        issued = forecast.day_predictions(spark, model, weather, "2025-03-01")
        assert sum(r.prediction is not None for r in issued) == 12
        results.append((json.loads((artifact / "thresholds.json").read_text()), sorted(issued),
                        [tree.toDebugString.split("\n", 1)[1] for tree in model.trees]))
    assert results[0] == results[1]
print("Forecast training cutoff, calibration, daily slots and weather gaps passed.")
spark.stop()
