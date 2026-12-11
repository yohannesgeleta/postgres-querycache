#!/usr/bin/env bash
# Run every workload several times and chart the averages.
#
#   benchmark/run_benchmarks.sh                         # 3 runs each of workload20/50/80
#   RUNS=5 benchmark/run_benchmarks.sh                  # more runs
#   WORKLOADS="workload80" benchmark/run_benchmarks.sh   # names from benchmark/workloads/
#
# Runs are interleaved (20, 50, 80, then 20, 50, 80 again, ...) so slow drift
# in the machine affects every workload alike. Each run starts from a freshly
# reset database with Postgres kept from idling, and is saved as
# results/runs/<workload>_run<N>.json. Then plot_results.py charts the mean of
# the runs, with whiskers from the lowest to the highest run.
set -euo pipefail
cd "$(dirname "$0")/.."   # project root

RUNS="${RUNS:-3}"
WORKLOADS="${WORKLOADS:-workload20 workload50 workload80}"
export RESET_DB=1 KEEP_AWAKE=1 CACHE_SIZE="${CACHE_SIZE:-20000}"

mkdir -p results/runs
for i in $(seq 1 "$RUNS"); do
  for w in $WORKLOADS; do
    echo "== run $i/$RUNS  $w  start $(date +%T)"
    WORKLOAD="benchmark/workloads/$w.jsonl.gz" RESULTS_OUT="results/runs/${w}_run${i}.json" \
      python3 -u benchmark/benchmark_workload.py | grep -E "speedup|Saved results"
  done
done

python3 benchmark/plot_results.py results/runs/*.json
