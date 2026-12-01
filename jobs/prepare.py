"""Normalize source cells and cache the historical weather response."""

import csv
import json
import math
import os
import shutil
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import urlopen
from zoneinfo import ZoneInfo

STATIONS = tuple(f"City {name} 132_11kV" for name in ("Central", "North", "South"))
SYDNEY = ZoneInfo("Australia/Sydney")
LAKE = Path(os.getenv("GRIDSTRESS_LAKE", "/data/lake"))
WEATHER_URL = (
    "https://archive-api.open-meteo.com/v1/archive?latitude=-33.8688"
    "&longitude=151.2093&start_date=2024-04-30&end_date=2025-04-30"
    "&hourly=temperature_2m,relative_humidity_2m&timezone=GMT"
)


def utc_time(day, label):
    hour, minute = map(int, label.split(":"))
    local = datetime.fromisoformat(day) + timedelta(hours=hour, minutes=minute)
    first = local.replace(tzinfo=SYDNEY)
    if first.utcoffset() != first.replace(fold=1).utcoffset():
        return None
    return first.astimezone(timezone.utc).isoformat()


def cells(source):
    dates = {(date(2024, 5, 1) + timedelta(days=i)).isoformat() for i in range(364)}
    labels = {f"{i // 60:02d}:{i % 60:02d}" for i in range(15, 1441, 15)}
    for station in STATIONS:
        with (source / f"{station} FY25.csv").open(
            encoding="utf-8-sig", newline=""
        ) as f:
            rows = csv.DictReader(f)
            if len(rows.fieldnames) != 100 or set(rows.fieldnames[4:]) != labels:
                raise ValueError(f"Unexpected time columns for {station}")
            seen = set()
            for row in rows:
                day = row["Date"]
                if (
                    row["Zone Substation"] != station
                    or row["Unit"] != "MW"
                    or day not in dates
                    or day in seen
                ):
                    raise ValueError(f"Invalid source row for {station} {day}")
                seen.add(day)
                for label in sorted(labels):
                    raw = row[label].strip()
                    try:
                        load = float(raw)
                    except ValueError:
                        load = math.nan
                    valid = math.isfinite(load) and load >= 0
                    stamp = utc_time(day, label)
                    quality = "ok"
                    if stamp is None:
                        quality = "unclear_time"
                    elif not valid:
                        quality = "invalid_load" if raw else "missing_load"
                    yield {
                        "substation_id": station,
                        "source_date": day,
                        "label": label,
                        "event_time": stamp,
                        "load_mw": load if valid else None,
                        "quality": quality,
                    }
            if seen != dates:
                raise ValueError(f"Missing dates for {station}: {sorted(dates - seen)}")


def prepare():
    raw = LAKE / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    source = Path(os.getenv("AUSGRID_INPUT", "/data/raw/ausgrid"))
    with TemporaryDirectory(dir=LAKE) as staging:
        stage = Path(staging)
        for station in STATIONS:
            name = f"{station} FY25.csv"
            shutil.copyfile(source / name, stage / name)
        prepared = stage / "cells.jsonl"
        with prepared.open("w") as f:
            for cell in cells(stage):
                print(json.dumps(cell), file=f)
        for csv_file in stage.glob("*.csv"):
            csv_file.replace(raw / csv_file.name)
        prepared.replace(LAKE / "cells.jsonl")
    cache = raw / "weather.json"
    if not cache.exists():
        with urlopen(WEATHER_URL, timeout=120) as response:
            data = response.read()
        hourly = json.loads(data)["hourly"]
        if (
            not hourly["time"]
            or len(
                {
                    len(hourly[k])
                    for k in ("time", "temperature_2m", "relative_humidity_2m")
                }
            )
            != 1
        ):
            raise ValueError("Incomplete hourly response")
        tmp = raw / "weather.tmp"
        tmp.write_bytes(data)
        tmp.replace(cache)


if __name__ == "__main__":
    prepare()
