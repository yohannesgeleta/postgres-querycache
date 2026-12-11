#!/usr/bin/env python3
"""
Unit checks for QueryCache's dependency analysis and invalidation matching.
Needs the dvdrental database (to read table/column names); runs no writes.

  python3 tests/test_analysis.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from querycache.cache import ANY_TABLE, QueryCache  # noqa: E402

qc = QueryCache(10)
failures = 0


def deps(sql):
    return qc._analyze_select(qc._normalize_sql(sql))


def F(sql):
    return {t: dict(d.filters) for t, d in deps(sql).items()}


def check(name, cond):
    global failures
    print(("PASS " if cond else "FAIL ") + name)
    failures += not cond


fs = frozenset

# ---- row filters -------------------------------------------------------
cr = """SELECT r.rental_id, r.rental_date, r.return_date, f.title
FROM rental r JOIN inventory i ON r.inventory_id = i.inventory_id JOIN film f ON i.film_id = f.film_id
WHERE r.customer_id = 42 ORDER BY r.rental_date DESC LIMIT 10 OFFSET 0;"""
d = deps(cr)
check("customer rentals: rental filtered by customer",
      F(cr) == {"rental": {"customer_id": fs({"42"})}, "inventory": {}, "film": {}})
check("customer rentals: last_update not referenced", "last_update" not in d["inventory"].cols)
check("unqualified column, single table", F("SELECT film_id, title FROM film WHERE film_id = 7;") == {"film": {"film_id": fs({"7"})}})
check("two filters", F("SELECT i.inventory_id FROM inventory i WHERE i.film_id = 3 AND i.store_id = 2")
      == {"inventory": {"film_id": fs({"3"}), "store_id": fs({"2"})}})
check("reversed equality", F("select * from film where 7 = film_id")["film"] == {"film_id": fs({"7"})})
check("leading zeros normalized", F("SELECT * FROM film WHERE film_id = 007") == {"film": {"film_id": fs({"7"})}})
check("decimal literal ignored", F("SELECT * FROM film WHERE rental_rate = 0.99 AND film_id = 3") == {"film": {"film_id": fs({"3"})}})

# ---- cases that must fall back to table level --------------------------
check("OR disables filters", F("SELECT * FROM film WHERE film_id = 1 OR film_id = 2") == {"film": {}})
check("AND..OR precedence disables", F("SELECT * FROM film WHERE film_id = 1 AND language_id = 1 OR rating = 'G'") == {"film": {}})
check("parenthesized OR keeps outer AND",
      F("SELECT * FROM film WHERE (rating = 'G' OR rating = 'PG') AND film_id = 5") == {"film": {"film_id": fs({"5"})}})
check("NOT ignored", F("SELECT * FROM film WHERE NOT film_id = 5") == {"film": {}})
check("subquery disables", all(not v for v in F(
    "SELECT * FROM rental WHERE customer_id = 1 AND inventory_id IN (SELECT inventory_id FROM inventory)").values()))
check("self join disables", F("SELECT 1 FROM rental a JOIN rental b ON a.inventory_id = b.inventory_id WHERE a.customer_id = 1") == {"rental": {}})
check("comma join disables", all(not v for v in F(
    "SELECT 1 FROM rental r, inventory i WHERE r.customer_id = 1 AND r.inventory_id = i.inventory_id").values()))
check("string literal not a filter", F("SELECT * FROM film WHERE film_id = '5'") == {"film": {}})
check("non-_id column not a filter", F("SELECT * FROM film WHERE length = 5") == {"film": {}})
check("between ok", F("SELECT film_id FROM film WHERE rental_rate BETWEEN 0.99 AND 2.99") == {"film": {}})

# ---- column usage ------------------------------------------------------
check("SELECT * => all columns", deps("SELECT * FROM inventory WHERE store_id = 1")["inventory"].table_cols is None)
check("t.* => all columns", deps("SELECT i.* FROM inventory i WHERE i.store_id = 1")["inventory"].table_cols is None)
check("whole-row ref => all columns", deps("SELECT row_to_json(i) FROM inventory i WHERE i.store_id = 1")["inventory"].table_cols is None)
check("count(*) is not SELECT *", deps("SELECT count(*) FROM inventory WHERE store_id = 1")["inventory"].table_cols is not None)
check("table_cols are real columns only",
      deps(cr)["inventory"].table_cols == fs({"inventory_id", "film_id"}))
check("view => ANY", ANY_TABLE in deps("SELECT * FROM film_list LIMIT 1"))
check("table name inside a string ignored", set(deps("SELECT film_id FROM film WHERE title = 'rental'")) == {"film"})

# ---- shape memoization -------------------------------------------------
qc._shapes.clear()
q = "SELECT f.title FROM film f WHERE f.film_id = {} LIMIT 10 OFFSET {}"
a, b = F(q.format(7, 20)), F(q.format(9, 30))
check("same shape analyzed once", len(qc._shapes) == 1)
check("per-query values substituted", a == {"film": {"film_id": fs({"7"})}} and b == {"film": {"film_id": fs({"9"})}})

# ---- event matching ----------------------------------------------------
def ev(**k):
    base = {"table": "inventory", "op": "UPDATE", "rows": 1,
            "keys": {"inventory_id": [9], "film_id": [3], "store_id": [2]}, "changed": ["last_update"]}
    base.update(k)
    return base


check("inventory touch skips customer rentals", not qc._affected(d, ev()))
check("touch hits query reading last_update",
      qc._affected(deps("SELECT i.inventory_id, i.last_update FROM inventory i WHERE i.film_id = 3 AND i.store_id = 2"), ev()))
check("touch skips other film/store",
      not qc._affected(deps("SELECT i.inventory_id, i.last_update FROM inventory i WHERE i.film_id = 3 AND i.store_id = 1"), ev()))
rv = {"table": "rental", "op": "INSERT", "rows": 1, "keys": {"customer_id": [42], "rental_id": [1]}}
check("rental insert hits same customer", qc._affected(d, rv))
check("rental insert skips other customer", not qc._affected(d, dict(rv, keys={"customer_id": [43]})))
check("truncate (no keys) hits", qc._affected(d, {"table": "rental", "op": "TRUNCATE"}))
check("unknown changed columns => hits", qc._affected(d, ev(changed=None)))

qc.close()
print(f"\n{'ALL PASSED' if not failures else f'{failures} FAILED'}")
sys.exit(1 if failures else 0)
