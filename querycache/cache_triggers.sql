-- Cache invalidation triggers for QueryCache (cache.py).
--
-- Every INSERT / UPDATE / DELETE / TRUNCATE on a public table sends a NOTIFY
-- on the 'cache_invalidate' channel describing what changed, e.g.
--   {"schema": "public", "table": "rental", "op": "UPDATE", "rows": 1,
--    "keys": {"rental_id": [16050], "customer_id": [42], "inventory_id": [7], ...},
--    "changed": ["return_date", "last_update"]}
--
--   rows     number of rows the statement affected (0 => nothing to invalidate)
--   keys     distinct values of every *_id column in the affected rows
--            (old AND new versions for UPDATE). Lets the cache drop only
--            results filtered on those ids.
--   changed  UPDATE only: columns whose value changed (rows paired by
--            primary key). null => unknown, treat as "every column".
--
-- If the payload would exceed NOTIFY's 8000-byte limit (huge multi-row
-- statements) or the op is TRUNCATE, "keys"/"changed" are omitted and the
-- cache falls back to dropping everything that reads the table.
--
-- Idempotent: safe to run repeatedly.
--   psql -d dvdrental -f querycache/cache_triggers.sql

SET client_min_messages = warning;

CREATE OR REPLACE FUNCTION public.cache_invalidate_notify()
RETURNS trigger
LANGUAGE plpgsql
AS $function$
DECLARE
  rows_src text;
  n_rows   bigint;
  keys     jsonb;
  changed  jsonb := NULL;
  pk_cond  text;
  payload  text;
BEGIN
  IF TG_OP = 'TRUNCATE' THEN
    PERFORM pg_notify('cache_invalidate', json_build_object(
      'schema', TG_TABLE_SCHEMA, 'table', TG_TABLE_NAME, 'op', TG_OP)::text);
    RETURN NULL;
  END IF;

  -- Transition tables: INSERT has new_rows, DELETE old_rows, UPDATE both.
  rows_src := CASE TG_OP
    WHEN 'INSERT' THEN 'SELECT to_jsonb(n) AS j FROM new_rows n'
    WHEN 'DELETE' THEN 'SELECT to_jsonb(o) AS j FROM old_rows o'
    ELSE 'SELECT to_jsonb(o) AS j FROM old_rows o UNION ALL SELECT to_jsonb(n) FROM new_rows n'
  END;

  EXECUTE format(
    'SELECT count(*) FROM %s',
    CASE WHEN TG_OP = 'DELETE' THEN 'old_rows' ELSE 'new_rows' END)
  INTO n_rows;

  EXECUTE format($q$
    SELECT COALESCE(jsonb_object_agg(k, v), '{}'::jsonb) FROM (
      SELECT e.key AS k, jsonb_agg(DISTINCT e.value) AS v
      FROM (%s) r, jsonb_each(r.j) e
      WHERE e.key LIKE '%%\_id' AND e.value <> 'null'::jsonb
      GROUP BY e.key) s$q$, rows_src)
  INTO keys;

  IF TG_OP = 'UPDATE' THEN
    SELECT string_agg(format('o.%1$I IS NOT DISTINCT FROM n.%1$I', a.attname), ' AND ')
      INTO pk_cond
      FROM pg_index i
      JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
     WHERE i.indrelid = TG_RELID AND i.indisprimary;

    IF pk_cond IS NOT NULL THEN
      EXECUTE format($q$
        SELECT CASE
          WHEN (SELECT count(*) FROM old_rows o JOIN new_rows n ON %1$s) = (SELECT count(*) FROM new_rows)
           AND (SELECT count(*) FROM old_rows) = (SELECT count(*) FROM new_rows)
          THEN COALESCE((
            SELECT jsonb_agg(DISTINCT e.key)
            FROM old_rows o JOIN new_rows n ON %1$s,
                 jsonb_each(to_jsonb(n)) e
            WHERE e.value IS DISTINCT FROM to_jsonb(o) -> e.key), '[]'::jsonb)
        END$q$, pk_cond)
      INTO changed;
    END IF;
  END IF;

  payload := jsonb_build_object(
    'schema', TG_TABLE_SCHEMA, 'table', TG_TABLE_NAME, 'op', TG_OP,
    'rows', n_rows, 'keys', keys, 'changed', changed)::text;

  IF length(payload) > 7900 THEN
    payload := jsonb_build_object(
      'schema', TG_TABLE_SCHEMA, 'table', TG_TABLE_NAME, 'op', TG_OP,
      'rows', n_rows)::text;
  END IF;

  PERFORM pg_notify('cache_invalidate', payload);
  RETURN NULL;
END;
$function$;

-- One statement-level trigger per event (transition tables allow only one
-- event per trigger) on every table in the public schema.
DO $$
DECLARE
  t text;
BEGIN
  FOR t IN SELECT tablename FROM pg_tables WHERE schemaname = 'public' LOOP
    -- previous single-trigger version
    EXECUTE format('DROP TRIGGER IF EXISTS %I ON public.%I', 'trg_cache_inv_' || t, t);

    EXECUTE format('DROP TRIGGER IF EXISTS %I ON public.%I', 'trg_cache_inv_ins_' || t, t);
    EXECUTE format(
      'CREATE TRIGGER %I AFTER INSERT ON public.%I REFERENCING NEW TABLE AS new_rows '
      'FOR EACH STATEMENT EXECUTE FUNCTION public.cache_invalidate_notify()',
      'trg_cache_inv_ins_' || t, t);

    EXECUTE format('DROP TRIGGER IF EXISTS %I ON public.%I', 'trg_cache_inv_upd_' || t, t);
    EXECUTE format(
      'CREATE TRIGGER %I AFTER UPDATE ON public.%I REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows '
      'FOR EACH STATEMENT EXECUTE FUNCTION public.cache_invalidate_notify()',
      'trg_cache_inv_upd_' || t, t);

    EXECUTE format('DROP TRIGGER IF EXISTS %I ON public.%I', 'trg_cache_inv_del_' || t, t);
    EXECUTE format(
      'CREATE TRIGGER %I AFTER DELETE ON public.%I REFERENCING OLD TABLE AS old_rows '
      'FOR EACH STATEMENT EXECUTE FUNCTION public.cache_invalidate_notify()',
      'trg_cache_inv_del_' || t, t);

    EXECUTE format('DROP TRIGGER IF EXISTS %I ON public.%I', 'trg_cache_inv_trunc_' || t, t);
    EXECUTE format(
      'CREATE TRIGGER %I AFTER TRUNCATE ON public.%I '
      'FOR EACH STATEMENT EXECUTE FUNCTION public.cache_invalidate_notify()',
      'trg_cache_inv_trunc_' || t, t);
  END LOOP;
END;
$$;
