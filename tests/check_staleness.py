#!/usr/bin/env python3
"""
End-to-end correctness check against the live dvdrental database.

Replays the first N sessions of a workload (writes included!) through
QueryCache and verifies:
  1. every cache hit equals a fresh query on a separate connection
     (no stale results);
  2. on every write event, the indexed candidate set contains every entry a
     brute-force scan of the whole cache would invalidate;
  3. the secondary indexes are consistent with the cache at the end.

  python3 tests/check_staleness.py [sessions=1500] [cache_size=20000] [workload=benchmark/workloads/workload80.jsonl.gz]

Note: the workload's writes really run, adding rental/payment rows.
Run db/reset_db.sh afterwards to restore the original data.
"""
import itertools
import json
import os
import sys
import time

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "benchmark"))
import psycopg2  # noqa: E402

from querycache import cache  # noqa: E402
from querycache import QueryCache  # noqa: E402
from workload_io import open_workload  # noqa: E402

N = int(sys.argv[1]) if len(sys.argv) > 1 else 1500
SIZE = int(sys.argv[2]) if len(sys.argv) > 2 else 20000
WORKLOAD = sys.argv[3] if len(sys.argv) > 3 else "benchmark/workloads/workload80.jsonl.gz"

index_misses = events_checked = 0


class CheckedCache(QueryCache):
    def _candidates(self, ev):
        global index_misses, events_checked
        cand = super()._candidates(ev)
        brute = {k for k, e in self.cache.store.items() if self._affected(e["deps"], ev)}
        events_checked += 1
        if not brute <= cand:
            index_misses += 1
            print("INDEX MISSED", ev, len(brute - cand))
        return cand


qc = CheckedCache(SIZE)
truth = psycopg2.connect(dbname=cache.DBNAME, user=cache.DBUSER, host=cache.DBHOST,
                         port=cache.DBPORT, password=cache.DBPASSWORD or None)
truth.autocommit = True
tc = truth.cursor()

hits = stale = tie_diffs = selects = writes = 0
t0 = time.time()
with open_workload(os.path.join(ROOT, WORKLOAD)) as f:
    sessions = (json.loads(l) for l in f)
    sessions = (s for s in sessions if "_meta" not in s)
    for sess in itertools.islice(sessions, N):
        for step in sess["steps"]:
            for _ in range(int(step.get("repeats", 1))):
                res = qc.execute(step["sql"], step["type"])
                if step["type"].upper() != "SELECT":
                    writes += 1
                    continue
                selects += 1
                if qc.last_was_hit:
                    hits += 1
                    tc.execute(step["sql"])
                    fresh = tc.fetchall()
                    if fresh != res:
                        tc.execute(step["sql"])
                        if tc.fetchall() != fresh or sorted(fresh) == sorted(res):
                            tie_diffs += 1   # nondeterministic ORDER BY ties, not staleness
                        else:
                            stale += 1
                            if stale <= 3:
                                print("STALE:", step["sql"][:200])


def walk(d):
    if isinstance(d, set):
        yield from d
    else:
        for v in d.values():
            yield from walk(v)


live = set(qc.cache.store)
dangling = sum(1 for idx in (qc.table_index, qc.unfiltered, qc.by_filter, qc.all_cols, qc.by_col)
               for k in walk(idx) if k not in live)
unindexed = sum(1 for k, e in qc.cache.store.items() for t in e["deps"] if k not in qc.table_index.get(t, ()))

print(f"{WORKLOAD}: sessions={N} cache={SIZE} selects={selects} writes={writes} "
      f"hits={hits} ({hits / max(selects, 1):.1%}) time={time.time() - t0:.0f}s")
print(f"stale={stale} tie_order_diffs={tie_diffs} events_checked={events_checked} "
      f"index_misses={index_misses} dangling={dangling} unindexed={unindexed}")
ok = stale == 0 and index_misses == 0 and dangling == 0 and unindexed == 0
print("ALL CHECKS PASSED" if ok else "CHECKS FAILED")
qc.close()
sys.exit(0 if ok else 1)
