import sys; sys.path.insert(0, '.')
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pit_demo import elexon as e
START, END = date(2026, 8, 29), date(2026, 11, 30)
jobs = []
for d in e.days(START, END):
    for ds in ("WINDFOR", "NDF", "FUELHH"):
        jobs.append((e.published_on, ds, d))
    jobs.append((e.market_index, None, d))
def run(j):
    f, ds, d = j
    rows = f(ds, d) if ds else f(d)
    return ds or "MID", len(rows)
with ThreadPoolExecutor(6) as ex:
    out = list(ex.map(run, jobs))
from collections import Counter
c = Counter(); [c.update({k: n}) for k, n in out]
print(c)
