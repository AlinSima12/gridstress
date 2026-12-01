"""Small Spark regression check using the same scorer as replay and history."""

from project import score
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("GridStress scoring check").getOrCreate()
groups = spark.createDataFrame(
    [("A", 8, True, 0, 4, 5, 20.0), ("A", 8, None, None, None, 2, 15.0)],
    "substation_id string,hour int,weekend boolean,season int,band int,depth int,median double",
)
limits = spark.createDataFrame([("A", 5.0)], "substation_id string, threshold double")
schema = (
    "substation_id string,hour int,weekend boolean,season int,band int,"
    "temperature double,humidity int,quality string,load_mw double"
)
cases = [
    (("A", 8, True, 0, 4, 21.0, 70, "ok", 20.0), ("ok", 20.0, False)),
    (("A", 8, True, 0, 4, 21.0, 70, "ok", 26.0), ("ok", 20.0, True)),
    (("A", 8, True, 0, 3, 17.0, 70, "ok", 9.0), ("ok", 15.0, True)),
    (("A", 9, True, 0, 4, 21.0, 70, "ok", 80.0), ("insufficient_history", None, False)),
    (("A", 8, True, 0, None, None, None, "ok", 80.0), ("missing_weather", 15.0, False)),
    (
        ("A", 8, True, 0, 4, 21.0, 70, "invalid_load", None),
        ("invalid_load", 20.0, False),
    ),
]
rows = [(*values, i) for i, (values, _) in enumerate(cases)]
result = score(spark.createDataFrame(rows, schema + ", id int"), groups, limits, "test")
actual = result.orderBy("id").select("status", "expected", "alert").collect()
assert actual == [expected for _, expected in cases], actual
print("Six scoring cases passed.")
