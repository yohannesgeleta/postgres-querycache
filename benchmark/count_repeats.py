#!/usr/bin/env python3
import json
import sys
from workload_io import open_workload
from collections import Counter, defaultdict

def normalize_sql(sql: str) -> str:
    # Light normalization to reduce superficial differences.
    # (Keeps it simple: strip + collapse whitespace + remove trailing semicolon)
    s = " ".join(sql.strip().rstrip(";").split())
    return s

def main():
    if len(sys.argv) < 2:
        print("Usage: python count_repeats.py <workload.jsonl[.gz]> [top_k]")
        sys.exit(1)

    path = sys.argv[1]
    top_k = int(sys.argv[2]) if len(sys.argv) >= 3 else 20

    # Global counts (accounts for repeats)
    exec_counts = Counter()      # query -> total executions
    first_seen = set()           # query strings seen at least once

    total_exec = 0
    total_unique = 0
    repeated_exec = 0  # executions beyond first occurrence globally

    # Session-level repetition metrics
    within_session_repeated_exec = 0  # repeated executions caused by repeats or duplicate steps inside same session
    across_sessions_repeated_exec = 0 # repeated executions due to appearing in a later session

    session_id = 0

    # Track which queries have been seen in previous sessions
    seen_before_session = set()

    with open_workload(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            session = json.loads(line)
            session_id += 1

            # Track per-session occurrences (by executions)
            session_exec_counts = Counter()

            for step in session.get("steps", []):
                sql = step.get("sql", "")
                if not sql:
                    continue
                q = normalize_sql(sql)
                r = int(step.get("repeats", 1))
                if r < 1:
                    r = 1

                # Update totals
                total_exec += r
                exec_counts[q] += r
                session_exec_counts[q] += r

            # Now compute within-session repeats:
            # If a query executed k times in the session, repeats within session are (k-1)
            for q, k in session_exec_counts.items():
                if k > 1:
                    within_session_repeated_exec += (k - 1)

            # Across-session repeats:
            # Count executions in this session for queries that were already seen in earlier sessions
            for q, k in session_exec_counts.items():
                if q in seen_before_session:
                    across_sessions_repeated_exec += k

            # Update seen set for future sessions
            seen_before_session.update(session_exec_counts.keys())

    total_unique = len(exec_counts)

    # Global repeated executions beyond first time globally:
    # For each query with total executions k, repeated executions = (k-1)
    repeated_exec = sum((k - 1) for k in exec_counts.values() if k > 1)

    repeat_ratio = (repeated_exec / total_exec) if total_exec else 0.0
    unique_ratio = (total_unique / total_exec) if total_exec else 0.0

    print("==== Repeat Analysis ====")
    print(f"File: {path}")
    print(f"Total sessions: {session_id}")
    print(f"Total query executions (accounts for repeats): {total_exec}")
    print(f"Unique queries (normalized): {total_unique}")
    print(f"Repeated executions (global, beyond first occurrence): {repeated_exec}")
    print(f"Global repeat ratio (repeated_exec / total_exec): {repeat_ratio:.4f}")
    print(f"Unique ratio (unique / total_exec): {unique_ratio:.4f}")
    print()
    print("---- Breakdown ----")
    print(f"Within-session repeated executions: {within_session_repeated_exec}")
    print(f"Across-sessions executions of previously seen queries: {across_sessions_repeated_exec}")
    print()
    print(f"Top {top_k} most executed queries:")
    for q, k in exec_counts.most_common(top_k):
        print(f"\nCount={k}")
        print(q)

if __name__ == "__main__":
    main()