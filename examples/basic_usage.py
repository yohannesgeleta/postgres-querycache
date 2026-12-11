#!/usr/bin/env python3
"""
Minimal QueryCache example: a miss, a hit, and a write that invalidates only
the affected result.
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from querycache import QueryCache  # noqa: E402


def show(label, qc, rows):
    print(f"{label:<38} {'hit ' if qc.last_was_hit else 'miss'}  {rows}")


qc = QueryCache(max_cache_size=20000)
try:
    show("film 1, first time", qc, qc.execute("SELECT title FROM film WHERE film_id = 1"))
    show("film 2, first time", qc, qc.execute("SELECT title FROM film WHERE film_id = 2"))
    show("film 1 again", qc, qc.execute("SELECT title FROM film WHERE film_id = 1"))

    qc.execute("UPDATE film SET title = 'Academy Dinosaur II' WHERE film_id = 1")
    print("-- updated film 1's title")

    show("film 2 again (unaffected: kept)", qc, qc.execute("SELECT title FROM film WHERE film_id = 2"))
    show("film 1 again (changed: refetched)", qc, qc.execute("SELECT title FROM film WHERE film_id = 1"))

    m = qc.get_metrics()
    print(f"\nhits {m['hits']}, misses {m['misses']}, invalidated entries {m['invalidated_entries']}")
finally:
    qc.close()
