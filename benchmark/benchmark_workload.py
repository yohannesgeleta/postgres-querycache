import json, time, statistics, os, subprocess, contextlib, multiprocessing
import sys

import psycopg2

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
from querycache import QueryCache  # noqa: E402
from workload_io import open_workload, workload_name  # noqa: E402

# ----------------------------
# Config
# ----------------------------
DBNAME = os.getenv("DBNAME", "dvdrental")
DBUSER = os.getenv("DBUSER")          # unset: PostgreSQL default (your OS user name)
DBPASSWORD = os.getenv("DBPASSWORD")
DBHOST = os.getenv("DBHOST", "localhost")
DBPORT = int(os.getenv("DBPORT", "5432"))

WORKLOAD = os.getenv("WORKLOAD", os.path.join(HERE, "workloads", "workload80.jsonl.gz"))

# If your jsonl starts with {"_meta": ...}, keep True
SKIP_META = True

# ----------------------------
# Helpers
# ----------------------------
def connect():
    kwargs = dict(dbname=DBNAME, user=DBUSER, host=DBHOST, port=DBPORT)
    if DBPASSWORD:
        kwargs["password"] = DBPASSWORD
    conn = psycopg2.connect(**kwargs)
    conn.autocommit = True
    return conn

def read_sessions(path):
    with open_workload(path) as f:
        for i, line in enumerate(f, 1):
            obj = json.loads(line)
            if SKIP_META and i == 1 and "_meta" in obj:
                continue
            yield obj

def exec_sql(cur, sql):
    cur.execute(sql)
    if cur.description:
        return cur.fetchall()
    return None

# ----------------------------
# Baseline runner (no cache)
# ----------------------------
def run_baseline(conn, workload_path):
    cur = conn.cursor()

    select_lat = []
    write_lat = []

    total_selects = 0
    total_writes = 0

    for sess in read_sessions(workload_path):
        for step in sess["steps"]:
            sql = step["sql"]
            typ = step["type"].upper()
            reps = int(step.get("repeats", 1))

            for _ in range(reps):
                t0 = time.perf_counter()
                exec_sql(cur, sql)
                dt = time.perf_counter() - t0

                if typ == "SELECT":
                    total_selects += 1
                    select_lat.append(dt)
                else:
                    total_writes += 1
                    write_lat.append(dt)

    cur.close()

    return {
        "total_selects": total_selects,
        "total_writes": total_writes,
        "avg_select_latency_s": statistics.mean(select_lat) if select_lat else 0.0,
        "p95_select_latency_s": statistics.quantiles(select_lat, n=20)[18] if len(select_lat) >= 20 else None,
        "avg_write_latency_s": statistics.mean(write_lat) if write_lat else 0.0,
    }

# ----------------------------
# Cached runner
# ----------------------------
def run_cached(conn, workload_path, cache_obj):
    """
    cache_obj must provide:
      - execute(sql, typ) -> result
      - stats dict with hits/misses/invalidate_time_s/invalidations/lookup_time_s/db_time_s
      - __len__ or cache_size property
    """
    select_lat = []
    hit_lat = []
    miss_lat = []
    write_lat = []

    total_selects = 0
    total_writes = 0

    for sess in read_sessions(workload_path):
        for step in sess["steps"]:
            sql = step["sql"]
            typ = step["type"].upper()
            reps = int(step.get("repeats", 1))

            for _ in range(reps):
                t0 = time.perf_counter()
                cache_obj.execute(sql, typ)  # cache decides hit/miss/invalidate
                dt = time.perf_counter() - t0

                if typ == "SELECT":
                    total_selects += 1
                    select_lat.append(dt)
                    # If your cache exposes "last_was_hit", record hit/miss lat split:
                    if getattr(cache_obj, "last_was_hit", None) is True:
                        hit_lat.append(dt)
                    elif getattr(cache_obj, "last_was_hit", None) is False:
                        miss_lat.append(dt)
                else:
                    total_writes += 1
                    write_lat.append(dt)

    # gather cache stats
    hits = cache_obj.stats.get("hits", 0)
    misses = cache_obj.stats.get("misses", 0)
    total_cache_selects = hits + misses
    hit_ratio = (hits / total_cache_selects) if total_cache_selects else 0.0

    invalidate_time = cache_obj.stats.get("invalidate_time_s", 0.0)
    invalidations = cache_obj.stats.get("invalidations", 0)
    inv_overhead = (invalidate_time / invalidations) if invalidations else 0.0

    cache_size = len(cache_obj) if hasattr(cache_obj, "__len__") else cache_obj.stats.get("cache_size")

    return {
        "total_selects": total_selects,
        "total_writes": total_writes,
        "cache_hit_ratio": hit_ratio,
        "avg_select_latency_s": statistics.mean(select_lat) if select_lat else 0.0,
        "avg_hit_latency_s": statistics.mean(hit_lat) if hit_lat else None,
        "avg_miss_latency_s": statistics.mean(miss_lat) if miss_lat else None,
        "p95_select_latency_s": statistics.quantiles(select_lat, n=20)[18] if len(select_lat) >= 20 else None,
        "avg_write_latency_s": statistics.mean(write_lat) if write_lat else 0.0,
        "invalidation_overhead_s_per_write": inv_overhead,
        "cache_size": cache_size,
        "raw_cache_stats": dict(cache_obj.stats),
    }

# ----------------------------
# Main
# ----------------------------
def reset_db():
    """With RESET_DB=1, restore the database to its original state first, so
    each pass starts from identical data (the workload's writes add rows)."""
    if os.getenv("RESET_DB") == "1":
        subprocess.run([os.path.join(ROOT, "db", "reset_db.sh")],
                       check=True)

KEEP_AWAKE = os.getenv("KEEP_AWAKE") == "1"

def _keep_awake_loop(stop):
    """Runs in its own process: keep one connection sending trivial queries."""
    conn = connect()
    cur = conn.cursor()
    while not stop.is_set():
        cur.execute("SELECT 1")
        cur.fetchall()
    conn.close()

@contextlib.contextmanager
def keep_awake():
    """
    With KEEP_AWAKE=1, keep Postgres busy for the duration of a pass.

    On this machine an idle Postgres backend slows down: after >= 0.5 ms with
    no query, the next query takes ~4x longer. The no-cache pass never pauses,
    but the cached pass does (runs of cache hits), so without this the cached
    pass's misses and writes are unfairly penalized. A separate process (not a
    thread: no GIL contention with the timed loop) runs SELECT 1 in a loop on
    its own connection; it runs during BOTH passes so they stay comparable.
    """
    if not KEEP_AWAKE:
        yield
        return
    stop = multiprocessing.Event()
    proc = multiprocessing.Process(target=_keep_awake_loop, args=(stop,), daemon=True)
    proc.start()
    time.sleep(0.5)   # let it connect and settle before timing starts
    try:
        yield
    finally:
        stop.set()
        proc.join(timeout=10)   # its connection must close before the next reset

def main():
    reset_db()
    with keep_awake():
        conn1 = connect()
        print("Running baseline (no cache)...")
        base = run_baseline(conn1, WORKLOAD)
        conn1.close()   # the reset drops the database: no open connections

    reset_db()
    with keep_awake():
        conn2 = connect()
        print("Running cached...")
        qc = QueryCache(max_cache_size=int(os.getenv("CACHE_SIZE", "200")))
        cached = run_cached(conn2, WORKLOAD, qc)
        qc.close()
        conn2.close()

    print("\n==== RESULTS ====")
    print("Baseline:", json.dumps(base, indent=2))
    print("Cached:", json.dumps(cached, indent=2))

    # Derived comparisons
    speedup = None
    if base["avg_select_latency_s"] > 0:
        speedup = base["avg_select_latency_s"] / cached["avg_select_latency_s"]
        print(f"\nAvg SELECT speedup (baseline / cached): {speedup:.2f}x")

    # Save for plot_results.py
    out = os.getenv("RESULTS_OUT") or os.path.join(
        ROOT, "results", workload_name(WORKLOAD) + ".json")
    os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
    with open(out, "w") as f:
        json.dump({
            "workload": WORKLOAD,
            "cache_size": qc.cache.maxsize,
            "reset_db": os.getenv("RESET_DB") == "1",
            "keep_awake": KEEP_AWAKE,
            "finished_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "baseline": base,
            "cached": cached,
            "speedup": speedup,
        }, f, indent=2)
    print(f"Saved results to {out}")

if __name__ == "__main__":
    main()