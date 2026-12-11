import json
import os
import re
import time
from collections import OrderedDict, namedtuple

import psycopg2

# ============== CONFIGURATION ===================

DBNAME = os.getenv("DBNAME", "dvdrental")
DBUSER = os.getenv("DBUSER")          # unset: PostgreSQL default (your OS user name)
DBPASSWORD = os.getenv("DBPASSWORD")
DBHOST = os.getenv("DBHOST", "localhost")
DBPORT = int(os.getenv("DBPORT", "5432"))

MAX_CACHE_SIZE = 100          # max number of cached query results
CHANNEL = "cache_invalidate"  # must match cache_triggers.sql

# Dependency marker for queries whose tables we can't identify (e.g. views):
# they are invalidated by a write to ANY table.
ANY_TABLE = "*"

_WORD_RE = re.compile(r"[a-z_][a-z0-9_]*")
# Single-quoted literals ('' escapes) and double-quoted identifiers.
_QUOTED_RE = re.compile(r"""('(?:[^']|'')*'|"(?:[^"]|"")*")""")
_COMMENT_RE = re.compile(r"--[^\n]*|/\*.*?\*/", re.S)

# FROM / JOIN items: table name and optional alias.
_FROM_ITEM_RE = re.compile(
    r"\b(?:from|join)\s+(?:only\s+)?(?:public\.)?([a-z_][a-z0-9_]*)"
    r"(?:\s+(?:as\s+)?([a-z_][a-z0-9_]*))?"
)
_NOT_ALIAS = {
    "on", "using", "join", "inner", "left", "right", "full", "cross", "natural",
    "outer", "lateral", "where", "group", "order", "limit", "offset", "having",
    "window", "union", "intersect", "except", "for", "fetch", "tablesample",
}
_WHERE_END_RE = re.compile(
    r"\b(?:group\s+by|order\s+by|limit|offset|having|window|fetch|for\s+(?:update|share|no\s+key|key))\b"
)
# Integer literals (not part of an identifier, a decimal, or a placeholder).
_INT_RE = re.compile(r"(?<![\w.?])\d+(?![\w.])")
# Top-level WHERE conjunct of the form  [alias.]xxx_id = ?N  (either side),
# where ?N is the placeholder for the query's N-th integer literal.
_EQ_RE = re.compile(r"^(?:([a-z_][a-z0-9_]*)\.)?([a-z_][a-z0-9_]*_id)\s*=\s*\?(\d+)$")
_EQ_REV_RE = re.compile(r"^\?(\d+)\s*=\s*(?:([a-z_][a-z0-9_]*)\.)?([a-z_][a-z0-9_]*_id)$")
SHAPE_CACHE_MAX = 10000   # distinct query shapes whose analysis is memoized
_STAR_RE = re.compile(r"\.\*|(?:\bselect|,)\s*(?:distinct\s+)?\*")

# How a cached query depends on one table:
#   filters: {column: frozenset(values as str)} -- only rows with these values
#            can affect the result ({} = any row can)
#   cols:    frozenset of words the query mentions (superset of the columns it
#            reads), or None if it may read every column (SELECT *, whole-row)
#   table_cols: the subset of `cols` that are real columns of this table
#            (None = every column); what the column index is keyed on
TableDep = namedtuple("TableDep", "filters cols table_cols")


# ============== LRU CACHE IMPLEMENTATION ===================

class LRUCache:
    """
    LRU cache on an OrderedDict.
    on_evict(key, value) is called whenever an entry is removed, so the
    owner can keep secondary indexes (table -> keys) in sync.
    """
    def __init__(self, maxsize=128, on_evict=None):
        self.maxsize = maxsize
        self.store = OrderedDict()
        self.on_evict = on_evict

    def get(self, key):
        if key not in self.store:
            return None
        self.store.move_to_end(key)
        return self.store[key]

    def put(self, key, value):
        if key in self.store:
            self.remove(key)
        while len(self.store) >= self.maxsize:
            old_key, old_val = self.store.popitem(last=False)
            if self.on_evict:
                self.on_evict(old_key, old_val)
        self.store[key] = value

    def remove(self, key):
        value = self.store.pop(key, None)
        if value is not None and self.on_evict:
            self.on_evict(key, value)
        return value

    def invalidate_all(self):
        n = len(self.store)
        self.store.clear()
        return n

    def __len__(self):
        return len(self.store)


# ============== QUERY CACHE ===================

class QueryCache:
    """
    Caches SELECT results; writes go to PostgreSQL.

    Invalidation: triggers from cache_triggers.sql NOTIFY on every write with
    the changed table, the *_id values of the affected rows and (for UPDATE)
    which columns changed. The cache LISTENs on the same connection it
    queries with, so a write made through this cache delivers its
    notification before execute() returns, while writes from other clients
    are picked up before the next query.

    A cached result is dropped only if the write could change it:
      - it reads the written table, and
      - for UPDATE, it mentions one of the changed columns, and
      - for every `t.xxx_id = N` filter in its WHERE clause on that table,
        an affected row has xxx_id = N.
    Anything the analysis can't prove safe falls back to table-level.
    """

    def __init__(self, max_cache_size=MAX_CACHE_SIZE):
        self.conn = self._connect()
        with self.conn.cursor() as cur:
            cur.execute(f"LISTEN {CHANNEL};")
        self.tables, self.views, self.columns = self._load_relation_names()

        self.cache = LRUCache(maxsize=max_cache_size, on_evict=self._unindex)
        # Secondary indexes so a write only examines entries it could affect
        # (scanning every entry of a table costs ~10 ms/write at 20k entries).
        self._shapes = {}       # query shape -> memoized _analyze_shape result
        self.table_index = {}   # table -> keys reading it (ANY_TABLE too)
        self.unfiltered = {}    # table -> keys with no row filter on it
        self.by_filter = {}     # table -> col -> value -> keys filtered on it
        self.all_cols = {}      # table -> keys that may read every column
        self.by_col = {}        # table -> col -> keys reading that column

        self.last_was_hit = None
        self.stats = {
            "hits": 0,
            "misses": 0,
            "invalidations": 0,          # invalidation events processed
            "invalidated_entries": 0,    # cache entries dropped by them
            "invalidate_time_s": 0.0,
            "lookup_time_s": 0.0,
            "db_time_s": 0.0,
        }

    # ---------- Connection ----------

    def _connect(self):
        kwargs = {"dbname": DBNAME, "user": DBUSER, "host": DBHOST, "port": DBPORT}
        if DBPASSWORD:
            kwargs["password"] = DBPASSWORD
        conn = psycopg2.connect(**kwargs)
        conn.autocommit = True  # NOTIFY is delivered at commit
        return conn

    def _load_relation_names(self):
        with self.conn.cursor() as cur:
            cur.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'public';")
            tables = {r[0] for r in cur.fetchall()}
            cur.execute(
                "SELECT viewname FROM pg_views WHERE schemaname = 'public' "
                "UNION SELECT matviewname FROM pg_matviews WHERE schemaname = 'public';"
            )
            views = {r[0] for r in cur.fetchall()}
            cur.execute(
                "SELECT table_name, column_name FROM information_schema.columns "
                "WHERE table_schema = 'public';"
            )
            columns = {}
            for t, c in cur.fetchall():
                columns.setdefault(t, set()).add(c)
        return tables, views, columns

    # ---------- Normalization & keying ----------

    def _normalize_sql(self, sql: str) -> str:
        """
        Canonical form for cache keys: comments removed, whitespace
        collapsed, trailing ';' dropped, and everything outside quoted
        literals/identifiers lowercased (PostgreSQL folds unquoted names and
        keywords anyway). Quoted text is kept byte-for-byte.
        A hand-rolled pass instead of sqlparse.format: sqlparse costs ~1 ms
        per query, more than many of the queries being cached.
        """
        parts = []
        for i, piece in enumerate(_QUOTED_RE.split(sql)):
            if i % 2:                      # quoted literal / identifier
                parts.append(piece)
            else:
                piece = _COMMENT_RE.sub(" ", piece)
                parts.append(" ".join(piece.lower().split()))
        norm = " ".join(p for p in parts if p)
        return norm.rstrip("; ").strip()

    @staticmethod
    def _make_cache_key(norm_sql: str, params=None) -> str:
        # The normalized text is itself a fine dict key; hashing it again
        # (sha256) only adds work on every lookup.
        return norm_sql if params is None else norm_sql + "|" + repr(params)

    @staticmethod
    def _is_select(norm_sql: str) -> bool:
        head = norm_sql.lstrip("( ").upper()
        if head.startswith("SELECT"):
            return True
        # A CTE is read-only unless it contains a data-modifying statement.
        return head.startswith("WITH") and not re.search(r"\b(INSERT|UPDATE|DELETE)\b", head)

    # ---------- Dependency analysis ----------

    @staticmethod
    def _code_only(norm_sql: str) -> str:
        """Normalized SQL with quoted literals blanked, for structural parsing."""
        return _QUOTED_RE.sub("''", norm_sql)

    def _tables_in(self, sql: str):
        """
        Tables a statement touches. Over-approximates: any word naming a
        public table counts. Views, or no recognizable table, => ANY_TABLE.
        """
        words = set(_WORD_RE.findall(self._code_only(self._normalize_sql(sql))))
        deps = words & self.tables
        if not deps or (words & self.views):
            deps.add(ANY_TABLE)
        return deps

    def _analyze_select(self, norm_sql: str):
        """
        Return {table: TableDep} describing what can invalidate this query.

        Queries that differ only in integer literals (ids, LIMIT/OFFSET) share
        one "shape": the text with each integer replaced by a numbered
        placeholder ?0, ?1, ... The structural analysis depends only on the
        shape, so it runs once per shape and is reused; per query we only
        substitute the actual literal values into the row filters.
        """
        lits = []

        def placeholder(m):
            lits.append(m.group(0))
            return f"?{len(lits) - 1}"

        shape = _INT_RE.sub(placeholder, self._code_only(norm_sql))
        template = self._shapes.get(shape)
        if template is None:
            template = self._analyze_shape(shape)
            if len(self._shapes) >= SHAPE_CACHE_MAX:
                self._shapes.clear()
            self._shapes[shape] = template

        # str(int(...)) so '007' matches the trigger's JSON value 7
        return {
            t: TableDep({c: frozenset(str(int(lits[i])) for i in idxs)
                         for c, idxs in filt.items()}, cols, tcols)
            for t, (filt, cols, tcols) in template.items()
        }

    def _analyze_shape(self, code: str):
        """
        Structural analysis of a query shape (literals blanked, integers as ?N).
        Returns {table: (filters {column: (literal index, ...)}, cols)}.
        """
        words = set(_WORD_RE.findall(code))
        tables = words & self.tables
        if not tables or (words & self.views):
            return {ANY_TABLE: ({}, None, None)}

        # alias -> table, from FROM/JOIN items
        aliases = {}
        declared = {}  # word -> times it appears as a declaration
        for m in _FROM_ITEM_RE.finditer(code):
            table, alias = m.group(1), m.group(2)
            if table not in self.tables:
                continue
            declared[table] = declared.get(table, 0) + 1
            if alias and alias not in _NOT_ALIAS:
                aliases[alias] = table
                declared[alias] = declared.get(alias, 0) + 1
            else:
                aliases.setdefault(table, table)

        # Column usage. SELECT * / t.* reads every column; so does a bare
        # alias used as a value (whole-row reference, e.g. row_to_json(r)).
        all_cols = set()
        if _STAR_RE.search(code):
            all_cols = set(tables)
        for name, table in aliases.items():
            uses = len(re.findall(rf"\b{re.escape(name)}\b(?!\s*\.)", code))
            if uses > declared.get(name, 0):
                all_cols.add(table)
        col_words = frozenset(words)

        filters = {t: {} for t in tables}
        # Row filters are only sound when every table occurrence is a plain
        # FROM/JOIN item we parsed, each table appears once (a filter on one
        # copy of a self-joined table says nothing about the other), and the
        # FROM list has no comma joins we might have mis-parsed.
        from_part = code[code.find(" from "):]
        w = re.search(r"\bwhere\b", from_part)
        from_part = from_part[:w.start()] if w else from_part
        safe = (self._single_select_block(code)
                and tables <= declared.keys()
                and all(declared[t] == 1 for t in tables)
                and "," not in re.sub(r"\([^()]*\)", "", from_part))
        if safe:
            for qual, col, idx in self._where_equalities(code):
                if qual is None:
                    if len(tables) != 1:
                        continue
                    table = next(iter(tables))
                else:
                    table = aliases.get(qual)
                    if table is None:
                        continue
                filters[table].setdefault(col, []).append(int(idx))

        return {
            t: ({c: tuple(v) for c, v in filters[t].items()},
                None if t in all_cols else col_words,
                None if t in all_cols else frozenset(col_words & self.columns.get(t, set())))
            for t in tables
        }

    @staticmethod
    def _single_select_block(code: str) -> bool:
        """True if there is no subquery, CTE or set operation."""
        return (len(re.findall(r"\bselect\b", code)) == 1
                and not re.search(r"\b(?:with|union|intersect|except)\b", code))

    @staticmethod
    def _where_equalities(code: str):
        """
        Yield (qualifier|None, column, literal index) for top-level WHERE
        conjuncts of the form [q.]xxx_id = ?N. Yields nothing if the WHERE clause has a
        top-level OR (then no conjunct is guaranteed to hold).
        """
        m = re.search(r"\bwhere\b", code)
        if not m:
            return
        clause = code[m.end():]
        end = _WHERE_END_RE.search(clause)
        if end:
            clause = clause[:end.start()]

        # split on top-level AND, reject top-level OR
        parts, depth, start, i = [], 0, 0, 0
        while i < len(clause):
            ch = clause[i]
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            elif depth == 0 and (i == 0 or clause[i - 1] == " "):
                if clause.startswith("or ", i):
                    return
                if clause.startswith("and ", i):
                    parts.append(clause[start:i])
                    start = i + 4
                    i += 4
                    continue
            i += 1
        parts.append(clause[start:])

        for p in parts:
            p = p.strip()
            m = _EQ_RE.match(p)
            if m:
                yield m.group(1), m.group(2), m.group(3)
                continue
            m = _EQ_REV_RE.match(p)
            if m:
                yield m.group(2), m.group(3), m.group(1)

    @staticmethod
    def _affected(deps, ev) -> bool:
        """Could write event `ev` change a result with dependencies `deps`?"""
        if ANY_TABLE in deps:
            return True
        dep = deps.get(ev.get("table"))
        if dep is None:
            return False
        keys = ev.get("keys")
        if keys is None:                      # TRUNCATE / oversized payload
            return True
        if ev.get("op") == "UPDATE":
            changed = ev.get("changed")
            if changed is not None and dep.cols is not None and dep.cols.isdisjoint(changed):
                return False
        for col, vals in dep.filters.items():
            ev_vals = keys.get(col)
            if ev_vals is None:               # column not reported: assume match
                continue
            if vals.isdisjoint(str(v) for v in ev_vals):
                return False
        return True

    # Index maintenance runs on every miss and eviction, so it is written out
    # directly rather than through a generic nested-path helper.

    def _index(self, key, deps):
        for t, dep in deps.items():
            self.table_index.setdefault(t, set()).add(key)
            if t == ANY_TABLE:
                continue
            if dep.filters:
                by_col_val = self.by_filter.setdefault(t, {})
                for col, vals in dep.filters.items():
                    by_val = by_col_val.setdefault(col, {})
                    for v in vals:
                        by_val.setdefault(v, set()).add(key)
            else:
                self.unfiltered.setdefault(t, set()).add(key)
            if dep.table_cols is None:
                self.all_cols.setdefault(t, set()).add(key)
            else:
                by_col = self.by_col.setdefault(t, {})
                for c in dep.table_cols:
                    by_col.setdefault(c, set()).add(key)

    @staticmethod
    def _discard(d, k, key):
        """Remove key from the set d[k], dropping d[k] once empty."""
        s = d.get(k)
        if s is not None:
            s.discard(key)
            if not s:
                del d[k]

    def _unindex(self, key, entry):
        for t, dep in entry["deps"].items():
            self._discard(self.table_index, t, key)
            if t == ANY_TABLE:
                continue
            if dep.filters:
                by_col_val = self.by_filter.get(t, {})
                for col, vals in dep.filters.items():
                    by_val = by_col_val.get(col)
                    if by_val is None:
                        continue
                    for v in vals:
                        self._discard(by_val, v, key)
                    if not by_val:
                        del by_col_val[col]
                if not by_col_val:
                    self.by_filter.pop(t, None)
            else:
                self._discard(self.unfiltered, t, key)
            if dep.table_cols is None:
                self._discard(self.all_cols, t, key)
            else:
                by_col = self.by_col.get(t, {})
                for c in dep.table_cols:
                    self._discard(by_col, c, key)
                if not by_col:
                    self.by_col.pop(t, None)

    def _candidates(self, ev):
        """Superset of cache keys `ev` may affect; each is then checked with _affected."""
        t = ev["table"]
        cand = set(self.table_index.get(ANY_TABLE, ()))
        keys = ev.get("keys")
        if keys is None:
            return cand | self.table_index.get(t, set())

        # entries whose row filters match the event's ids
        rows = set(self.unfiltered.get(t, ()))
        for col, by_val in self.by_filter.get(t, {}).items():
            ev_vals = keys.get(col)
            if ev_vals is None:                 # id not reported: all of them
                for ks in by_val.values():
                    rows |= ks
            else:
                for v in ev_vals:
                    rows |= by_val.get(str(v), set())

        changed = ev.get("changed") if ev.get("op") == "UPDATE" else None
        if changed is not None:
            # ...that also read a changed column
            cols = set(self.all_cols.get(t, ()))
            by_col = self.by_col.get(t, {})
            for c in changed:
                cols |= by_col.get(c, set())
            rows &= cols
        return cand | rows

    # ---------- Invalidation ----------

    def _drain_notifications(self):
        """Return pending NOTIFY payloads (already received on self.conn)."""
        events = []
        while self.conn.notifies:
            n = self.conn.notifies.pop(0)
            try:
                events.append(json.loads(n.payload))
            except (ValueError, TypeError):
                events.append({})
        return events

    def _flush_all(self):
        for idx in (self.table_index, self.unfiltered, self.by_filter, self.all_cols, self.by_col):
            idx.clear()
        return self.cache.invalidate_all()

    def _apply_events(self, events):
        if not events:
            return
        t0 = time.perf_counter()
        dropped = 0
        for ev in events:
            if not isinstance(ev, dict) or not ev.get("table"):
                dropped += self._flush_all()      # unknown payload: be safe
                continue
            if ev.get("rows") == 0:
                continue                          # statement changed nothing
            for k in self._candidates(ev):
                entry = self.cache.store.get(k)
                if entry is not None and self._affected(entry["deps"], ev):
                    self.cache.remove(k)
                    dropped += 1
        self.stats["invalidate_time_s"] += time.perf_counter() - t0
        self.stats["invalidations"] += len(events)
        self.stats["invalidated_entries"] += dropped

    def poll_invalidations(self):
        """Pick up notifications from other clients' writes (non-blocking)."""
        self.conn.poll()
        self._apply_events(self._drain_notifications())

    # ---------- Core API ----------

    def execute(self, sql: str, typ: str = None, params=None):
        """
        Run a statement through the cache.
        typ: optional 'SELECT' / 'INSERT' / 'UPDATE' / 'DELETE' hint;
        when omitted the statement text decides.
        Returns rows (list of tuples), or [] for statements without results.
        """
        self.poll_invalidations()

        norm = self._normalize_sql(sql)
        is_select = (typ.upper() == "SELECT") if typ else self._is_select(norm)

        if not is_select:
            self.last_was_hit = None
            result = self._execute_query(sql, params)
            # The trigger's NOTIFY for our own write arrives with the command
            # result. If it didn't (no trigger on that table), invalidate
            # every table the statement mentions so we never serve stale data.
            events = self._drain_notifications()
            if not events:
                tables = self._tables_in(sql) - {ANY_TABLE}
                events = [{"table": t} for t in tables] or [{}]
            self._apply_events(events)
            return result

        t0 = time.perf_counter()
        key = self._make_cache_key(norm, params)
        entry = self.cache.get(key)
        self.stats["lookup_time_s"] += time.perf_counter() - t0

        if entry is not None:
            self.stats["hits"] += 1
            self.last_was_hit = True
            entry["last_access"] = time.time()
            entry["hits"] += 1
            return entry["result"]

        self.stats["misses"] += 1
        self.last_was_hit = False
        result = self._execute_query(sql, params)

        now = time.time()
        # Parameterized queries: values aren't in the text, so don't trust
        # row filters derived from it -- depend on whole tables instead.
        deps = self._analyze_select(norm)
        if params is not None:
            deps = {t: d._replace(filters={}) for t, d in deps.items()}
        self.cache.put(key, {
            "result": result,
            "deps": deps,
            "created_at": now,
            "last_access": now,
            "hits": 0,
        })
        self._index(key, deps)
        # A write that committed while this SELECT ran may have notified us;
        # apply it now so the result we just stored is dropped if affected.
        self._apply_events(self._drain_notifications())
        return result

    # Backwards-compatible name
    def run_query(self, sql: str, params=None):
        return self.execute(sql, params=params)

    def _execute_query(self, sql: str, params=None):
        t0 = time.perf_counter()
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall() if cur.description else []
        self.stats["db_time_s"] += time.perf_counter() - t0
        return rows

    # ---------- Metrics ----------

    @property
    def hits(self):
        return self.stats["hits"]

    @property
    def misses(self):
        return self.stats["misses"]

    def get_metrics(self):
        s = self.stats
        total = s["hits"] + s["misses"]
        return {
            "cache_size": len(self.cache),
            "hits": s["hits"],
            "misses": s["misses"],
            "hit_ratio": s["hits"] / total if total else 0.0,
            "invalidations": s["invalidations"],
            "invalidated_entries": s["invalidated_entries"],
            "invalidate_time_s": s["invalidate_time_s"],
            "invalidation_overhead_s_per_event":
                s["invalidate_time_s"] / s["invalidations"] if s["invalidations"] else 0.0,
            "lookup_time_s": s["lookup_time_s"],
            "db_time_s": s["db_time_s"],
        }

    def close(self):
        self.conn.close()

    def __len__(self):
        return len(self.cache)


# ============== SIMPLE TEST / DEMO ===================

if __name__ == "__main__":
    qc = QueryCache(max_cache_size=50)
    test_sql = "SELECT COUNT(*) FROM rental WHERE staff_id = 1;"

    for label in ("First run (miss)", "Second run (hit)"):
        t0 = time.perf_counter()
        rows = qc.execute(test_sql)
        print(f"{label}: {rows} time = {time.perf_counter() - t0:.6f}s hit={qc.last_was_hit}")

    print("Metrics:", json.dumps(qc.get_metrics(), indent=2))
    qc.close()
