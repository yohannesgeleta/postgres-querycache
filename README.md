# QueryCache

An application-side result cache for PostgreSQL with trigger-driven, per-row invalidation, plus a reproducible benchmark that measures when caching pays off.

![Benchmark results by workload](results/workload_comparison.png)

## Synopsis

Many web applications send the same read queries again and again: a product page, a popular listing, a customer's history. **QueryCache** sits between the application and PostgreSQL:

- **SELECTs** are answered from an in-memory LRU cache when the same query has been seen before. Otherwise they go to the database and the result is stored.
- **Writes** (INSERT, UPDATE, DELETE, TRUNCATE) are never cached. Database triggers announce each change over `LISTEN/NOTIFY`, and the cache drops only the stored results the change could affect.

Invalidation is fine-grained:
- **By row:** a new rental for customer 42 drops `... WHERE customer_id = 42` but keeps the cached results for customer 43.
- **By column:** an UPDATE that only changes `return_date` keeps results that never read that column.

The cache never serves stale data. That is checked against the live database by `tests/check_staleness.py`.

The project is tested on PostgreSQL's widely used `dvdrental` sample database (a DVD rental store: films, inventory, customers, rentals, payments). It uses synthetic workloads that model website sessions with a controlled share of repeated queries.

**Headline result:** with the database reset before every pass and averaged over 3 runs, the cache makes SELECTs **2.07x faster** when 80% of queries repeat. It reaches **1.26x** at 50% and **1.05x** at 20%. It is **5% slower** on a workload where only 2% of queries hit. See [Results](#results).

## Contents

- [Synopsis](#synopsis)
- [How it works](#how-it-works)
- [Project files](#project-files)
- [Pipeline](#pipeline)
- [Quick start](#quick-start)
- [Results](#results)
- [Limitations](#limitations)
- [License](#license)

## How it works

```
 application ──execute(sql)──▶ QueryCache ──miss / write──▶ PostgreSQL
                                   ▲                            │
                                   │   NOTIFY cache_invalidate  │ AFTER triggers
                                   └────────────────────────────┘ (querycache/cache_triggers.sql)
```

### 1. Lookup

`QueryCache.execute(sql, typ, params)` normalizes the SQL and uses the result as the cache key:
- comments are stripped
- whitespace is collapsed
- everything outside quoted text is lowercased

Queries that differ only in formatting share one cache entry. A hit is returned straight from the LRU cache (about 0.006 ms).

### 2. Dependency analysis (on a miss)

Before storing a result, the cache records what that result depends on:

| What it records | Example |
|---|---|
| Tables read (views are treated as depending on every table) | `rental`, `inventory`, `film` |
| Key filters: equality filters on `*_id` columns in the top-level `WHERE` | `customer_id = 42` |
| Columns referenced, per table (`*` means all columns) | `rental.return_date` |

The analysis is memoized per *query shape*: integer literals are replaced with placeholders, so `customer_id = 42` and `customer_id = 43` reuse the same analysis. Queries whose structure the analyzer can't fully trust fall back to table-level dependencies. That includes top-level `OR`, comma joins, self-joins and multiple `SELECT` blocks.

### 3. Invalidation

[`cache_triggers.sql`](querycache/cache_triggers.sql) installs statement-level `AFTER` triggers on every public table. Each statement sends one JSON notification:

```json
{"schema": "public", "table": "rental", "op": "UPDATE", "rows": 1,
 "keys": {"rental_id": [16050], "customer_id": [42], "inventory_id": [7]},
 "changed": ["return_date", "last_update"]}
```

- **`keys`:** the distinct `*_id` values in the old and new rows.
- **`changed`:** for UPDATEs only, the columns that actually changed (rows are paired by primary key).

A cached entry is dropped when **all** of the following hold:
1. it reads the changed table;
2. it either has no key filter on that table, or its filter values overlap `keys`;
3. for an UPDATE, it reads at least one column in `changed`.

Secondary indexes (by table, by filter value and by column) find candidate entries without scanning the whole cache. With 20,000 entries, a write costs about 0.11–0.14 ms of invalidation work.

**Fallbacks:**
- TRUNCATE drops everything that reads the table.
- Notifications over the 8 KB `NOTIFY` limit drop everything that reads the table.
- If a write produces no notification at all, the cache drops everything that reads the written table.

## Project files

```
postgres-querycache/
├── querycache/          the cache: the part you would reuse
├── benchmark/           everything that produced the results
│   └── workloads/       the four benchmark workloads (gzip-compressed)
├── db/                  database reset script and schema reference
├── examples/            a short, runnable usage example
├── tests/               unit checks and an end-to-end staleness check
└── results/             benchmark output and the chart
```

All commands below are run from the project root.

### `querycache/`: the cache

| File | Purpose |
|---|---|
| [`cache.py`](querycache/cache.py) | `QueryCache` (normalization, dependency analysis, indexed invalidation, metrics) and `LRUCache`. Main API: `execute(sql, typ=None, params=None)`, `get_metrics()`, `close()`. |
| [`cache_triggers.sql`](querycache/cache_triggers.sql) | Installs the `cache_invalidate_notify()` trigger function and INSERT/UPDATE/DELETE/TRUNCATE triggers on every public table. Safe to run repeatedly. |
| [`__init__.py`](querycache/__init__.py) | Makes the folder a package: `from querycache import QueryCache`. |

### `benchmark/`: measuring the cache

| File | Purpose |
|---|---|
| [`run_benchmarks.sh`](benchmark/run_benchmarks.sh) | The one command that reproduces all results. Runs every workload several times, interleaved, with a reset database and the keep-awake load, saving each run to `results/runs/`. Then draws the chart. |
| [`benchmark_workload.py`](benchmark/benchmark_workload.py) | Replays one workload twice: once directly against PostgreSQL (baseline) and once through `QueryCache`. Reports average and p95 SELECT latency, hit ratio, hit/miss/write latency and invalidation cost, and saves JSON. |
| [`plot_results.py`](benchmark/plot_results.py) | Draws `results/workload_comparison.png`: average latency, hit ratio and speedup per workload. With repeated runs, bars show the mean and whiskers show the range from the lowest to the highest run. |
| [`generate_workload.py`](benchmark/generate_workload.py) | Builds a workload file from real `dvdrental` ids. Sessions follow themes (browsing films, checking inventory, a customer's rentals), revisit popular pages, and include FK-safe writes (rent, return, inventory updates). `GLOBAL_REPEAT_RATIO` sets the share of SELECTs that repeat an earlier query. |
| [`count_repeats.py`](benchmark/count_repeats.py) | Reports how often queries repeat in a workload file and lists the most repeated ones. |
| [`workload_io.py`](benchmark/workload_io.py) | Opens workload files, compressed (`.jsonl.gz`) or plain (`.jsonl`), for every script that reads or writes them. |
| `workloads/workload20.jsonl.gz`, `workload50.jsonl.gz`, `workload80.jsonl.gz` | Generated workloads with 20%, 50% and 80% repeated SELECTs. Each has 20,000 sessions, 280,459 SELECTs and about 12,700 writes. Stored gzip-compressed (about 4 MB each instead of 80 MB). |
| `workloads/workload_20k_400k_rr01.jsonl.gz` | Older read-only workload from a previous generator: 400,000 SELECTs, 10% repeats, no writes, and a heavier query mix. |

**Workload format (JSON Lines, optionally gzip-compressed).** An optional first line holds `{"_meta": {...}}`. Every other line is one session:

```json
{"session_id": 1, "theme": "actor_browse", "steps": [
  {"step": 1, "type": "SELECT", "repeats": 1, "sql": "SELECT ... FROM film ...", "description": "..."}
]}
```

### `db/`: the database

| File | Purpose |
|---|---|
| [`reset_db.sh`](db/reset_db.sh) | Restores `dvdrental` to its original data by copying the template database `dvdrental_pristine`. Builds the template from `dvdrental.tar` (plus triggers) on first use, or with `--rebuild`. |
| [`schema.sql`](db/schema.sql) | Plain-SQL schema dump of `dvdrental` (15 tables), for reference. Nothing runs it. |

`dvdrental.tar`, the sample database itself, is not included in the repository: see [Set up the database](#set-up-the-database).

### `examples/` and `tests/`

| File | Purpose |
|---|---|
| [`examples/basic_usage.py`](examples/basic_usage.py) | Shows a miss, a hit, and a write that invalidates only the affected result. Changes one film title, so run `db/reset_db.sh` afterwards. |
| [`tests/test_analysis.py`](tests/test_analysis.py) | 35 unit checks of dependency analysis and invalidation matching. Needs the database; runs no writes. |
| [`tests/check_staleness.py`](tests/check_staleness.py) | End-to-end check. It replays part of a workload, **writes included**, and verifies three things: every cache hit equals a fresh query, the indexed invalidation finds everything a brute-force scan would, and the indexes stay consistent. Run `db/reset_db.sh` afterwards. |

### `results/`

| Path | Contents |
|---|---|
| `results/runs/` | One JSON file per benchmark run (`<workload>_run<N>.json`). These are the current results. |
| `results/workload_comparison.png` | The chart above. |

## Pipeline

```
dvdrental.tar ──db/reset_db.sh──▶ dvdrental_pristine (template, with triggers)
                                      │ copied before every pass
                                      ▼
benchmark/                                      (driven by benchmark/run_benchmarks.sh)
  generate_workload.py ──▶ workloads/*.jsonl.gz ──▶ benchmark_workload.py ──▶ results/runs/*.json ──▶ plot_results.py ──▶ chart
```

1. **Database setup:** `reset_db.sh` restores `dvdrental.tar` into a template database, installs the triggers and runs `VACUUM ANALYZE`. Every benchmark pass starts from a fresh copy, because the workloads' writes add rows.
2. **Workload generation:** `generate_workload.py` reads real ids from the database and writes a JSONL workload with a target repeat ratio.
3. **Benchmark:** `benchmark_workload.py` runs two passes over the same workload.
   - **Baseline pass:** every statement goes straight to PostgreSQL.
   - **Cached pass:** every statement goes through `QueryCache`.

   Each pass gets a freshly reset database. Only time spent inside the database or cache call is measured.
4. **Repeats:** `run_benchmarks.sh` does step 3 three times per workload, alternating workloads so machine drift affects them equally.
5. **Reporting:** `plot_results.py` aggregates the runs and draws the chart.

### Benchmark methodology notes

- **Reset before every pass.** Without it, each run adds rentals and payments, so later baselines run against a larger database and the comparison drifts.
- **Keep-awake load (`KEEP_AWAKE=1`).** On macOS, a PostgreSQL backend left idle for about 0.5 ms or more answers its next query about 4x slower.
  - The baseline pass never pauses.
  - The cached pass does pause, during runs of cache hits, which unfairly penalized its misses and writes.
  - The fix: a separate process runs `SELECT 1` in a loop on its own connection during **both** passes. That mimics a busy production server and keeps the passes comparable.
- **Cache size 20,000 results** for all reported runs (`CACHE_SIZE`; the code default is 200).

## Quick start

### Requirements

- PostgreSQL (tested with 16) with `createdb`, `dropdb`, `pg_restore` and `psql` on `PATH`
- Python 3 (tested with 3.11) with `psycopg2` and `matplotlib`

```bash
pip install -r requirements.txt
```

### Configuration

All scripts read their connection settings from environment variables:

| Variable | Default |
|---|---|
| `DBNAME` | `dvdrental` |
| `DBUSER` | PostgreSQL's default: your operating-system user name |
| `DBPASSWORD` | none |
| `DBHOST` | `localhost` |
| `DBPORT` | `5432` |

### Set up the database

Download the `dvdrental` sample database ([details](https://neon.com/postgresql/getting-started/postgresql-sample-database)) and unzip it into the project folder, giving `dvdrental.tar`:

```bash
curl -LO https://neon.com/postgresqltutorial/dvdrental.zip && unzip dvdrental.zip
```

Then build the template on first use and create `dvdrental` with triggers installed:

```bash
db/reset_db.sh
```

### Use the cache

```python
from querycache import QueryCache

qc = QueryCache(max_cache_size=20000)
rows = qc.execute("SELECT title FROM film WHERE film_id = 1")   # miss: goes to the database
rows = qc.execute("SELECT title FROM film WHERE film_id = 1")   # hit
qc.execute("UPDATE film SET title = 'New' WHERE film_id = 1")   # drops only entries for film 1
print(qc.last_was_hit, qc.get_metrics())
qc.close()
```

Or run the example, which prints each step (it changes one film title, so reset afterwards):

```bash
python3 examples/basic_usage.py && db/reset_db.sh
```

### Run the tests

```bash
python3 tests/test_analysis.py
```

```bash
python3 tests/check_staleness.py 1500 20000 benchmark/workloads/workload80.jsonl.gz && db/reset_db.sh
```

### Generate a workload

```bash
GLOBAL_REPEAT_RATIO=0.5 OUT_JSONL=benchmark/workloads/workload50.jsonl.gz python3 benchmark/generate_workload.py
```

### Benchmark

Run one workload once:

```bash
RESET_DB=1 KEEP_AWAKE=1 CACHE_SIZE=20000 WORKLOAD=benchmark/workloads/workload80.jsonl.gz python3 benchmark/benchmark_workload.py
```

Run everything three times and redraw the chart (about 20 minutes for the three generated workloads):

```bash
benchmark/run_benchmarks.sh
```

Run a chosen set of workloads with a different number of runs:

```bash
RUNS=5 WORKLOADS="workload20 workload80" benchmark/run_benchmarks.sh
```

Redraw the chart from existing results:

```bash
python3 benchmark/plot_results.py
```

## Results

All numbers are means of 3 runs, with the database reset before every pass, the keep-awake load on and a 20,000-entry cache. Runs were made on a single Mac with PostgreSQL 16 on localhost. "Repeats" is the share of SELECTs in the workload that repeat an earlier query; "hit ratio" is the share actually answered from the cache.

### SELECT latency

| Workload | Hit ratio | No cache | With cache | Speedup (range over 3 runs) |
|---|---|---|---|---|
| 10% repeats (read-only)\* | 2.1% | 0.337 ms | 0.355 ms | **0.95x** (0.94–0.96) |
| 20% repeats | 16.2% | 0.226 ms | 0.214 ms | **1.05x** (1.04–1.06) |
| 50% repeats | 32.7% | 0.219 ms | 0.175 ms | **1.26x** (1.25–1.26) |
| 80% repeats | 63.0% | 0.217 ms | 0.105 ms | **2.07x** (2.04–2.11) |

\* The read-only workload comes from an older generator with a heavier query mix, so its absolute latencies are not directly comparable with the others.

### Where the time goes

| Workload | Cache hit | Cache miss | p95 SELECT, no cache → cache | Write, no cache → cache | Invalidation per write | Entries dropped per write |
|---|---|---|---|---|---|---|
| 10% (read-only) | 0.007 ms | 0.363 ms | 0.78 → 0.81 ms | (no writes) | (no writes) | (no writes) |
| 20% | 0.006 ms | 0.255 ms | 0.91 → 0.93 ms | 0.38 → 0.54 ms | 0.14 ms | 1.7 |
| 50% | 0.006 ms | 0.257 ms | 0.87 → 0.88 ms | 0.37 → 0.53 ms | 0.13 ms | 1.3 |
| 80% | 0.006 ms | 0.274 ms | 0.83 → **0.44 ms** | 0.37 → 0.50 ms | 0.11 ms | 1.0 |

### Findings

1. **The benefit follows the hit ratio.** A hit costs about 0.006 ms, roughly 35x less than a database query. A miss costs about 0.03–0.06 ms more than going to the database directly, for the lookup, dependency analysis and storing the result. The cache breaks even at about 7–12% hits, depending on how expensive the queries are, and doubles SELECT throughput at 63% hits.
2. **Repeats aren't the same as hits.**
   - **Read-only workload:** 10% of its SELECTs repeat, but only 2.1% hit. With about 390,000 distinct queries and room for 20,000 results, most results are evicted before their repeat arrives. A larger cache, or a policy that favors frequently used queries, would capture more of them.
   - **80% workload:** 78% of SELECTs repeat, but 63% hit. The gap comes from evictions and from invalidation by writes.
3. **Invalidation is precise.** Each write drops only 1–1.7 cached results on average, out of up to 20,000. A coarse "flush the table" strategy would discard far more. Writes cost about 0.12–0.16 ms more with the cache, which covers the trigger notification and the index lookup.
4. **Tail latency improves only with a high hit ratio.** At 80% repeats, p95 SELECT latency is nearly halved. At lower hit ratios it's unchanged, because the slowest queries are still misses.
5. **The results are stable.** Speedups varied by at most ±3% across runs. Hit ratios were identical run to run, since the cache's behavior is deterministic.

### Measurement history

Earlier benchmark rounds during development show why the methodology matters. Each row fixes one more problem; the raw files from these rounds aren't kept, since they came from earlier versions of the code.

| Setup | 20% | 50% | 80% |
|---|---|---|---|
| Before the per-miss optimization | 0.81x | 0.94x | 1.45x |
| After the per-miss optimization (shape memoization, direct indexing) | 0.97x | 1.10x | 1.73x |
| Plus database reset before every pass | 1.04x | 1.16x | 1.11x\*\* |
| Plus keep-awake load (current, mean of 3 runs) | **1.05x** | **1.26x** | **2.07x** |

\*\* At 80% repeats, idle gaps between cache hits slowed the cached pass's misses from about 0.27 ms to 0.55 ms. The keep-awake load removed this measurement artifact.

## Limitations

- **Single process.** The cache lives in one Python process with one database connection. Several application servers would each need their own cache, or a shared one.
- **Notifications are asynchronous.** Writes made through the cache are invalidated before `execute()` returns. Writes from *other* clients are applied the next time the cache is used. Between those two moments, a result can be briefly stale.
- **Heuristic SQL analysis.** Dependency analysis is regex-based, not a full SQL parser. Anything it doesn't fully understand falls back to coarser, still-safe invalidation. Views depend on every table.
- **Key filters only on `*_id` columns.** Fine-grained invalidation needs equality filters on `*_id` columns in the top-level `WHERE`. Other filters (dates, ranges, text) fall back to table-level invalidation.
- **Local benchmarks.** All measurements were made on localhost, where database round trips are cheap. Over a network, every hit saves a round trip, so the speedups here are conservative.

## License

The code is released under the [MIT License](LICENSE). The `dvdrental` sample database is not part of this repository and is distributed separately by its publisher.
