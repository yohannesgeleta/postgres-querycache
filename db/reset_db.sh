#!/usr/bin/env bash
# Reset the dvdrental database to its original state before a benchmark.
#
#   db/reset_db.sh            # recreate dvdrental from the pristine template
#   db/reset_db.sh --rebuild  # also rebuild the template from dvdrental.tar
#
# dvdrental.tar is expected in the project root (see README).
#
# The template "dvdrental_pristine" is dvdrental.tar restored once, plus the
# cache invalidation triggers (querycache/cache_triggers.sql). Copying it with
# CREATE DATABASE ... TEMPLATE takes about a second, so every benchmark run can
# start from identical data instead of the rows earlier runs inserted.
set -euo pipefail
cd "$(dirname "$0")/.."   # project root

DB="${DBNAME:-dvdrental}"
TEMPLATE="${DB}_pristine"

if [[ "${1:-}" == "--rebuild" ]] || ! psql -d postgres -Atc "SELECT 1 FROM pg_database WHERE datname = '$TEMPLATE'" | grep -q 1; then
  if [[ ! -f dvdrental.tar ]]; then
    echo "dvdrental.tar not found. Download the sample database and unzip it here:" >&2
    echo "  curl -LO https://neon.com/postgresqltutorial/dvdrental.zip && unzip dvdrental.zip" >&2
    echo "  (details: https://neon.com/postgresql/getting-started/postgresql-sample-database)" >&2
    exit 1
  fi
  echo "Building $TEMPLATE from dvdrental.tar ..."
  dropdb --if-exists "$TEMPLATE"
  createdb "$TEMPLATE"
  pg_restore --no-owner --no-privileges -d "$TEMPLATE" dvdrental.tar
  psql -d "$TEMPLATE" -v ON_ERROR_STOP=1 -q -f querycache/cache_triggers.sql
  psql -d "$TEMPLATE" -q -c "VACUUM ANALYZE"
fi

dropdb --if-exists "$DB"
createdb -T "$TEMPLATE" "$DB"
psql -d "$DB" -q -c "ANALYZE"
echo "Reset $DB: $(psql -d "$DB" -Atc "SELECT count(*) FROM rental") rentals, $(psql -d "$DB" -Atc "SELECT count(*) FROM payment") payments"
