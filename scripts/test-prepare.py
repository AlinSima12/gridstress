import hashlib
import os
import shutil
import subprocess
import sys
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "jobs"))
from prepare import STATIONS, cells, utc_time

assert utc_time("2025-03-01", "24:00") == utc_time("2025-03-02", "00:00")
assert utc_time("2024-10-06", "02:15") is None
assert utc_time("2025-04-06", "02:15") is None
counts = Counter()
for row in cells(root / "Ausgrid Distribution Zone Substation Data FY25"):
    counts["total"] += 1
    counts["missing"] += row["load_mw"] is None
assert counts == {"total": 104832, "missing": 2838}, counts
print(counts)

# Exercise the prepare entry point without changing the real lake or source files.
with TemporaryDirectory() as tmp:
    lake = Path(tmp) / "lake"
    source = Path(tmp) / "inputs"
    source.mkdir()
    (lake / "raw").mkdir(parents=True)
    (lake / "raw/weather.json").write_text("{}")
    for station in STATIONS:
        name = f"{station} FY25.csv"
        shutil.copyfile(
            root / "Ausgrid Distribution Zone Substation Data FY25" / name,
            source / name,
        )
    env = dict(os.environ, GRIDSTRESS_LAKE=str(lake), AUSGRID_INPUT=str(source))
    cmd = [sys.executable, str(root / "jobs/prepare.py")]
    subprocess.run(cmd, env=env, check=True)

    def hashes():
        return {
            p: hashlib.sha256(p.read_bytes()).digest()
            for p in lake.rglob("*")
            if p.is_file()
        }

    before = hashes()
    last_station = source / name
    rows = last_station.read_bytes().splitlines(keepends=True)
    last_station.write_bytes(b"".join(rows[:-1]))
    failed = subprocess.run(cmd, env=env, check=False, capture_output=True, text=True)
    assert failed.returncode and "Missing dates" in failed.stderr
    assert hashes() == before
    print(
        "Truncated station input rejected; every published file matches the prior build."
    )
