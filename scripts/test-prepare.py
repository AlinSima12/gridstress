import sys
from collections import Counter
from pathlib import Path

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root / "jobs"))
from prepare import cells, utc_time

assert utc_time("2025-03-01", "24:00") == utc_time("2025-03-02", "00:00")
assert utc_time("2024-10-06", "02:15") is None
assert utc_time("2025-04-06", "02:15") is None
counts = Counter()
for row in cells(root / "Ausgrid Distribution Zone Substation Data FY25"):
    counts["total"] += 1
    counts["missing"] += row["load_mw"] is None
assert counts == {"total": 104832, "missing": 2838}, counts
print(counts)
