#!/usr/bin/env python3
import os, json, random, hashlib
import psycopg2
from workload_io import open_workload
from collections import defaultdict

# -------------------------
# DB config
# -------------------------
DBNAME = os.getenv("DBNAME", "dvdrental")
DBUSER = os.getenv("DBUSER")          # unset: PostgreSQL default (your OS user name)
DBPASSWORD = os.getenv("DBPASSWORD")
DBHOST = os.getenv("DBHOST", "localhost")
DBPORT = int(os.getenv("DBPORT", "5432"))

# -------------------------
# Workload config
# -------------------------
N_SESSIONS = int(os.getenv("N_SESSIONS", "20000"))
MIN_STEPS = int(os.getenv("MIN_STEPS", "10"))
MAX_STEPS = int(os.getenv("MAX_STEPS", "20"))

# SELECTs per session (writes may add extra steps, we cap total)
MIN_SELECTS_PER_SESSION = int(os.getenv("MIN_SELECTS_PER_SESSION", "10"))
MAX_SELECTS_PER_SESSION = int(os.getenv("MAX_SELECTS_PER_SESSION", "18"))

# Global repeat ratio applies to SELECT executions only
TARGET_GLOBAL_REPEAT_RATIO = float(os.getenv("GLOBAL_REPEAT_RATIO", "0.80"))
# Website “hot pages” (repeat sources)
POPULAR_REPEAT_PROB = float(os.getenv("POPULAR_REPEAT_PROB", "0.85"))
POPULAR_PAGES_PER_SESSION = int(os.getenv("POPULAR_PAGES_PER_SESSION", "3"))

# Writes (optional, FK-safe, static; no deletes)
ENABLE_WRITES = int(os.getenv("ENABLE_WRITES", "1"))  # 1 or 0
RENT_PROB = float(os.getenv("RENT_PROB", "0.20"))
RETURN_PROB = float(os.getenv("RETURN_PROB", "0.50"))
INV_TOUCH_PROB = float(os.getenv("INV_TOUCH_PROB", "0.15"))

# Output
OUT_JSONL = os.getenv("OUT_JSONL", "workload.jsonl.gz")   # .gz => gzip-compressed
SEED = int(os.getenv("SEED", "7"))
random.seed(SEED)

# Performance / memory
RESERVOIR_MAX = int(os.getenv("RESERVOIR_MAX", "80000"))  # stored prior uniques for repeat sampling

# -------------------------
# Helpers
# -------------------------
def connect():
    kwargs = dict(dbname=DBNAME, user=DBUSER, host=DBHOST, port=DBPORT)
    if DBPASSWORD:
        kwargs["password"] = DBPASSWORD
    conn = psycopg2.connect(**kwargs)
    conn.autocommit = True
    return conn

def fetch_list(cur, sql):
    cur.execute(sql)
    return [r[0] for r in cur.fetchall()]

def fetch_pairs(cur, sql):
    cur.execute(sql)
    return cur.fetchall()

def norm_sql(sql: str) -> str:
    return " ".join(sql.strip().rstrip(";").split())

def sql_key(sql: str) -> int:
    # 64-bit key for memory efficiency
    n = norm_sql(sql)
    d = hashlib.blake2b(n.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(d, "big", signed=False)

def make_step(step, typ, sql, desc, repeats=1):
    return {"step": step, "type": typ, "repeats": int(repeats), "sql": sql, "description": desc}

def random_limit_offset():
    # Big ranges => huge uniqueness space (critical for large workloads)
    limit = random.randint(10, 50)
    offset = random.randrange(0, 1001, 10)  # 0..5000 step 5
    return limit, offset

def choose_keyword_from_titles(titles):
    t = random.choice(titles)
    parts = [p.strip().lower() for p in t.replace(":", " ").replace("-", " ").split() if p.isalpha()]
    if not parts:
        return "love"
    return random.choice([p for p in parts if len(p) >= 4] or parts)

# -------------------------
# Pools from dvdrental
# -------------------------
def build_pools(cur):
    pools = {}
    pools["category"] = fetch_list(cur, "SELECT name FROM category;")
    pools["actors"] = fetch_pairs(cur, "SELECT first_name, last_name FROM actor;")
    pools["customers"] = fetch_list(cur, "SELECT customer_id FROM customer;")
    pools["staff"] = fetch_list(cur, "SELECT staff_id FROM staff;")
    pools["stores"] = fetch_list(cur, "SELECT store_id FROM store;")
    pools["film_ids"] = fetch_list(cur, "SELECT film_id FROM film;")
    pools["titles"] = fetch_list(cur, "SELECT title FROM film;")
    pools["ratings"] = fetch_list(cur, "SELECT DISTINCT rating FROM film;")

    # inventory tuples: (inventory_id, film_id, store_id)
    cur.execute("SELECT inventory_id, film_id, store_id FROM inventory;")
    pools["inventory"] = cur.fetchall()
    if not pools["inventory"]:
        raise RuntimeError("No inventory rows found in dvdrental.")
    return pools

# -------------------------
# SQL templates (website-like)
# -------------------------
def q_customer_recent_rentals(customer_id, limit, offset):
    return f"""
SELECT r.rental_id, r.rental_date, r.return_date, f.title
FROM rental r
JOIN inventory i ON r.inventory_id = i.inventory_id
JOIN film f ON i.film_id = f.film_id
WHERE r.customer_id = {customer_id}
ORDER BY r.rental_date DESC
LIMIT {limit} OFFSET {offset};
""".strip()

def q_customer_recent_payments(customer_id, limit, offset):
    return f"""
SELECT p.payment_id, p.amount, p.payment_date
FROM payment p
WHERE p.customer_id = {customer_id}
ORDER BY p.payment_date DESC
LIMIT {limit} OFFSET {offset};
""".strip()

def q_film_detail(film_id):
    return f"""
SELECT film_id, title, description, rental_rate, rating, length, release_year
FROM film
WHERE film_id = {film_id};
""".strip()

def q_actor_films(first, last, limit, offset):
    first = first.replace("'", "''")
    last = last.replace("'", "''")
    return f"""
SELECT f.film_id, f.title, f.rental_rate, f.rating
FROM film f
JOIN film_actor fa ON f.film_id = fa.film_id
JOIN actor a ON fa.actor_id = a.actor_id
WHERE a.first_name = '{first}' AND a.last_name = '{last}'
ORDER BY f.rental_rate DESC, f.title
LIMIT {limit} OFFSET {offset};
""".strip()

def q_category_browse(category_name, limit, offset):
    cat = category_name.replace("'", "''")
    return f"""
SELECT f.film_id, f.title, f.rental_rate, f.rating
FROM film f
JOIN film_category fc ON f.film_id = fc.film_id
JOIN category c ON fc.category_id = c.category_id
WHERE c.name = '{cat}'
ORDER BY f.rental_rate DESC, f.title
LIMIT {limit} OFFSET {offset};
""".strip()

def q_store_inventory(store_id, limit, offset):
    return f"""
SELECT i.inventory_id, f.title, i.store_id
FROM inventory i
JOIN film f ON i.film_id = f.film_id
WHERE i.store_id = {store_id}
ORDER BY f.title
LIMIT {limit} OFFSET {offset};
""".strip()

def q_title_search(keyword, limit, offset):
    kw = keyword.replace("'", "''")
    return f"""
SELECT film_id, title, rental_rate, rating
FROM film
WHERE lower(title) LIKE '%' || lower('{kw}') || '%'
ORDER BY rental_rate DESC, title
LIMIT {limit} OFFSET {offset};
""".strip()

def q_price_band(min_rate, max_rate, limit, offset):
    return f"""
SELECT film_id, title, rental_rate, rating
FROM film
WHERE rental_rate BETWEEN {min_rate:.2f} AND {max_rate:.2f}
ORDER BY rental_rate DESC, title
LIMIT {limit} OFFSET {offset};
""".strip()

def q_rating_filter(rating, limit, offset):
    r = rating.replace("'", "''")
    return f"""
SELECT film_id, title, rental_rate, rating
FROM film
WHERE rating = '{r}'
ORDER BY rental_rate DESC, title
LIMIT {limit} OFFSET {offset};
""".strip()

def q_film_actors(film_id, limit, offset):
    return f"""
SELECT a.actor_id, a.first_name, a.last_name
FROM film_actor fa
JOIN actor a ON a.actor_id = fa.actor_id
WHERE fa.film_id = {film_id}
ORDER BY a.last_name, a.first_name
LIMIT {limit} OFFSET {offset};
""".strip()

def q_film_categories(film_id, limit, offset):
    return f"""
SELECT c.category_id, c.name
FROM film_category fc
JOIN category c ON c.category_id = fc.category_id
WHERE fc.film_id = {film_id}
ORDER BY c.name
LIMIT {limit} OFFSET {offset};
""".strip()

def q_film_inventory_by_store(film_id, store_id, limit, offset):
    return f"""
SELECT i.inventory_id, i.store_id, i.last_update
FROM inventory i
WHERE i.film_id = {film_id} AND i.store_id = {store_id}
ORDER BY i.inventory_id
LIMIT {limit} OFFSET {offset};
""".strip()

# -------------------------
# FK-safe static writes (no deletes)
# -------------------------
def w_rent(inventory_id, customer_id, staff_id):
    rental = f"""
INSERT INTO rental (rental_id, rental_date, inventory_id, customer_id, staff_id, last_update)
VALUES (nextval('rental_rental_id_seq'), NOW(), {inventory_id}, {customer_id}, {staff_id}, NOW());
""".strip()
    payment = f"""
INSERT INTO payment (payment_id, customer_id, staff_id, rental_id, amount, payment_date)
VALUES (nextval('payment_payment_id_seq'), {customer_id}, {staff_id}, currval('rental_rental_id_seq'), 4.99, NOW());
""".strip()
    return rental, payment

def w_return_last_rental():
    return """
UPDATE rental
SET return_date = NOW(), last_update = NOW()
WHERE rental_id = currval('rental_rental_id_seq');
""".strip()

def w_inventory_touch(inventory_id):
    return f"UPDATE inventory SET last_update = NOW() WHERE inventory_id = {inventory_id};"

# -------------------------
# Session theming (non-uniform!)
# -------------------------
THEMES = [
    "category_browse", "actor_browse", "store_supply", "price_compare",
    "customer_history", "search_flow", "mixed"
]

def build_session_plan(theme, total_selects):
    """
    Produce a list of 'families' to execute, with realistic browsing paths.
    """
    if theme == "category_browse":
        base = ["category","category","film","film","actor","price","category","store","search"]
    elif theme == "actor_browse":
        base = ["actor","actor","film","film","category","price","search","actor"]
    elif theme == "store_supply":
        base = ["store","store","category","film","store","search","price","store"]
    elif theme == "price_compare":
        base = ["price","price","category","film","search","price","rating","film"]
    elif theme == "customer_history":
        base = ["cust_rentals","cust_payments","cust_rentals","film","search","cust_payments","film"]
    elif theme == "search_flow":
        base = ["search","search","film","actor","category","search","film","price"]
    else:
        base = ["category","search","film","actor","store","price","rating","film","cust_rentals"]

    families = base[:]
    while len(families) < total_selects:
        families.append(random.choice(["category","film","search","actor","price","store","rating","cust_rentals","cust_payments"]))
    return families[:total_selects]

# -------------------------
# Global repeat budget controller (STRICT)
# -------------------------
class RepeatBudget:
    """
    Enforce global repeats among SELECT executions:
      repeats = total_exec - unique_exec
    Target repeats = round(rate * total_exec)
    """
    def __init__(self, total_exec, rate):
        self.total_exec = total_exec
        self.target_repeats = int(round(rate * total_exec))
        self.remaining_exec = total_exec
        self.remaining_repeats = self.target_repeats

        self.seen_keys = set()
        self.reservoir_sql = []   # store unique SQLs to repeat from
        self.emitted = 0

    def want_repeat_now(self):
        if self.remaining_exec <= 0 or self.remaining_repeats <= 0:
            return False
        p = self.remaining_repeats / self.remaining_exec
        return random.random() < p

    def record_exec(self, sql: str):
        self.remaining_exec -= 1
        k = sql_key(sql)
        is_repeat = (k in self.seen_keys)
        if is_repeat and self.remaining_repeats > 0:
            self.remaining_repeats -= 1
        else:
            # only store uniques
            self.seen_keys.add(k)
            if len(self.reservoir_sql) < RESERVOIR_MAX:
                self.reservoir_sql.append(sql)
            else:
                # reservoir sampling replacement
                j = random.randint(0, self.emitted) if self.emitted > 0 else 0
                if j < RESERVOIR_MAX:
                    self.reservoir_sql[j] = sql
        self.emitted += 1

    def pick_repeat_sql(self) -> str:
        if not self.reservoir_sql:
            return None
        return random.choice(self.reservoir_sql)

    def ensure_unique_sql(self, candidate_fn, fallback_fn, themed_tries=200, max_tries=20000) -> str:
        # Try themed family first; small families (e.g. one of 2 stores) run
        # out of unseen variants, so give up on the theme quickly.
        for _ in range(themed_tries):
            sql = candidate_fn()
            if sql_key(sql) not in self.seen_keys:
                return sql

        # Fall back to high-cardinality SQL
        for _ in range(max_tries):
            sql = fallback_fn()
            if sql_key(sql) not in self.seen_keys:
                return sql

        raise RuntimeError(
            "Failed to generate a globally unique SQL even after fallback. "
            "Increase offset/limit ranges or add more query families."
        )

# -------------------------
# Candidate SQL generator using session context
# -------------------------
def make_candidate_sql(family, pools, ctx):
    limit, offset = random_limit_offset()

    if family == "cust_rentals":
        cid = random.choice([ctx["customer_id"], random.choice(pools["customers"])])
        return q_customer_recent_rentals(cid, limit, offset)

    if family == "cust_payments":
        cid = random.choice([ctx["customer_id"], random.choice(pools["customers"])])
        return q_customer_recent_payments(cid, limit, offset)

    if family == "film":
        fid = random.choice([ctx["film_id"], random.choice(pools["film_ids"])])

        # Choose a realistic "film page" action (high-cardinality variants)
        variant = random.choices(
            population=["detail", "actors", "categories", "inventory"],
            weights=[15, 35, 20, 30],
            k=1
        )[0]

        if variant == "detail":
            return q_film_detail(fid)

        limit, offset = random_limit_offset()

        if variant == "actors":
            return q_film_actors(fid, limit, offset)

        if variant == "categories":
            return q_film_categories(fid, limit, offset)

        # inventory variant
        sid = random.choice([ctx["store_id"], random.choice(pools["stores"])])
        return q_film_inventory_by_store(fid, sid, limit, offset)

    if family == "actor":
        a1, a2 = random.choice([ctx["actor"], random.choice(pools["actors"])])
        return q_actor_films(a1, a2, limit, offset)

    if family == "category":
        cat = random.choice([ctx["category"], random.choice(pools["category"])])
        return q_category_browse(cat, limit, offset)

    if family == "store":
        sid = random.choice([ctx["store_id"], random.choice(pools["stores"])])
        return q_store_inventory(sid, limit, offset)

    if family == "rating":
        r = random.choice(pools["ratings"]) if pools["ratings"] else "PG"
        return q_rating_filter(r, limit, offset)

    if family == "price":
        lo, hi = random.choice([(0.99,1.99),(1.99,2.99),(2.99,4.99),(0.99,5.99)])
        return q_price_band(lo, hi, limit, offset)

    # search
    kw = random.choice([ctx["keyword"], choose_keyword_from_titles(pools["titles"])])
    return q_title_search(kw, limit, offset)

def build_popular_pool(pools):
    # “Hot pages” (OFFSET 0) that are realistic repeats
    cat = random.choice(pools["category"])
    store = random.choice(pools["stores"])
    rating = random.choice(pools["ratings"]) if pools["ratings"] else "PG"
    lim = random.choice([10, 20, 50])
    return [
        q_category_browse(cat, lim, 0),
        q_store_inventory(store, lim, 0),
        q_price_band(0.99, 2.99, lim, 0),
        q_rating_filter(rating, lim, 0),
    ]

def make_high_cardinality_sql(pools):
    """
    Generate a SELECT with very large uniqueness space.
    Used only if a themed family is exhausted.
    """
    limit, offset = random_limit_offset()

    pick = random.choice([
        "cust_rentals",
        "cust_payments",
        "actor",
        "category",
        "store",
        "title"
    ])

    if pick == "cust_rentals":
        return q_customer_recent_rentals(
            random.choice(pools["customers"]), limit, offset
        )

    if pick == "cust_payments":
        return q_customer_recent_payments(
            random.choice(pools["customers"]), limit, offset
        )

    if pick == "actor":
        a1, a2 = random.choice(pools["actors"])
        return q_actor_films(a1, a2, limit, offset)

    if pick == "category":
        return q_category_browse(
            random.choice(pools["category"]), limit, offset
        )

    if pick == "store":
        return q_store_inventory(
            random.choice(pools["stores"]), limit, offset
        )

    # title search
    return q_title_search(
        choose_keyword_from_titles(pools["titles"]), limit, offset
    )

# -------------------------
# Main
# -------------------------
def main():
    conn = connect()
    cur = conn.cursor()
    pools = build_pools(cur)

    # Plan select executions
    planned_selects_per_session = []
    planned_select_exec = 0
    for _ in range(N_SESSIONS):
        s = random.randint(MIN_SELECTS_PER_SESSION, MAX_SELECTS_PER_SESSION)
        planned_selects_per_session.append(s)
        planned_select_exec += s

    budget = RepeatBudget(planned_select_exec, TARGET_GLOBAL_REPEAT_RATIO)

    print("CONFIG:",
          {"N_SESSIONS": N_SESSIONS,
           "MIN_STEPS": MIN_STEPS, "MAX_STEPS": MAX_STEPS,
           "MIN_SELECTS": MIN_SELECTS_PER_SESSION, "MAX_SELECTS": MAX_SELECTS_PER_SESSION,
           "planned_select_exec": planned_select_exec,
           "GLOBAL_REPEAT_RATIO": TARGET_GLOBAL_REPEAT_RATIO,
           "target_repeat_exec": budget.target_repeats,
           "OUT_JSONL": OUT_JSONL,
           "SEED": SEED})

    popular_pool = build_popular_pool(pools)

    with open_workload(OUT_JSONL, "w") as out:
        # write metadata line (helps you verify settings later)
        out.write(json.dumps({"_meta": {
            "global_repeat_ratio_selects": TARGET_GLOBAL_REPEAT_RATIO,
            "planned_select_exec": planned_select_exec,
            "sessions": N_SESSIONS,
            "seed": SEED
        }}) + "\n")

        for sid in range(1, N_SESSIONS + 1):
            steps = []
            step_num = 1
            popular_used = 0

            # session context for “related browsing”
            ctx = {
                "category": random.choice(pools["category"]),
                "actor": random.choice(pools["actors"]),
                "customer_id": random.choice(pools["customers"]),
                "store_id": random.choice(pools["stores"]),
                "film_id": random.choice(pools["film_ids"]),
                "keyword": choose_keyword_from_titles(pools["titles"])
            }

            theme = random.choice(THEMES)
            num_selects = planned_selects_per_session[sid - 1]
            families = build_session_plan(theme, num_selects)

            # SELECT steps with global repeat budget
            for fam in families:
                if budget.want_repeat_now():
                    # Repeat slot: prefer popular “hot pages” sometimes
                    if random.random() < POPULAR_REPEAT_PROB and popular_used < POPULAR_PAGES_PER_SESSION:
                        sql = random.choice(popular_pool)
                        popular_used += 1
                    else:
                        sql = budget.pick_repeat_sql()
                        if sql is None:
                            sql = budget.ensure_unique_sql(
                                lambda: make_candidate_sql(fam, pools, ctx),
                                lambda: make_high_cardinality_sql(pools)
                            )
                else:
                    # New query from this step's planned family (category,
                    # film, search, ...), so the session follows its theme.
                    sql = budget.ensure_unique_sql(
                        lambda: make_candidate_sql(fam, pools, ctx),
                        lambda: make_high_cardinality_sql(pools)
                    )
                steps.append(make_step(step_num, "SELECT", sql, f"{theme}: {fam}"))
                step_num += 1
                budget.record_exec(sql)

            # Optional writes (FK-safe)
            if ENABLE_WRITES:
                if random.random() < RENT_PROB and len(steps) < MAX_STEPS:
                    inv_id, _, _ = random.choice(pools["inventory"])
                    cid = random.choice(pools["customers"])
                    stf = random.choice(pools["staff"])
                    rent_sql, pay_sql = w_rent(inv_id, cid, stf)
                    if len(steps) < MAX_STEPS:
                        steps.append(make_step(step_num, "INSERT", rent_sql, "Rent movie")); step_num += 1
                    if len(steps) < MAX_STEPS:
                        steps.append(make_step(step_num, "INSERT", pay_sql, "Payment")); step_num += 1
                    if random.random() < RETURN_PROB and len(steps) < MAX_STEPS:
                        steps.append(make_step(step_num, "UPDATE", w_return_last_rental(), "Return movie")); step_num += 1

                if random.random() < INV_TOUCH_PROB and len(steps) < MAX_STEPS:
                    inv_id2, _, _ = random.choice(pools["inventory"])
                    steps.append(make_step(step_num, "UPDATE", w_inventory_touch(inv_id2), "Inventory touch")); step_num += 1

            # Pad to MIN_STEPS (only adds SELECTs; still counted in budget if we record them)
            while len(steps) < MIN_STEPS:
                pad_fam = random.choice(["category", "film", "search", "store"])
                sql = budget.ensure_unique_sql(
                    lambda: make_candidate_sql(pad_fam, pools, ctx),
                    lambda: make_high_cardinality_sql(pools)
                )
                steps.append(make_step(step_num, "SELECT", sql, "Padding browse"))
                step_num += 1
                budget.record_exec(sql)

            # Cap total steps
            if len(steps) > MAX_STEPS:
                steps = steps[:MAX_STEPS]

            out.write(json.dumps({"session_id": sid, "theme": theme, "steps": steps}) + "\n")

            if sid % 1000 == 0:
                print(f"generated {sid}/{N_SESSIONS} | remaining repeat budget: {budget.remaining_repeats}")

    cur.close()
    conn.close()
    print("Done:", OUT_JSONL)
    print("Remaining repeats (should be near 0):", budget.remaining_repeats)

if __name__ == "__main__":
    main()