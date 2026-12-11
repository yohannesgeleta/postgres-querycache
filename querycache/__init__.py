"""
QueryCache: an application-side PostgreSQL query-result cache with
trigger-driven, per-row invalidation.

    from querycache import QueryCache

    qc = QueryCache(max_cache_size=20000)
    rows = qc.execute("SELECT title FROM film WHERE film_id = 1")

Install the invalidation triggers first: querycache/cache_triggers.sql.
"""
from .cache import ANY_TABLE, LRUCache, QueryCache

__all__ = ["QueryCache", "LRUCache", "ANY_TABLE"]
