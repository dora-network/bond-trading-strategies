#!/usr/bin/env bash
# Rebase every owned sequence on a Postgres database to max(column)+1.
# Run on the TARGET (eu-west-1) database AFTER DROP SUBSCRIPTION and BEFORE
# starting the eu services: logical replication does not replicate sequences.
set -euo pipefail

: "${1:?usage: fix-sequences.sh <target-dsn>}"
DSN=$1

GEN=$(psql "$DSN" -At -c "
SELECT format(
  'SELECT setval(%L::regclass, (SELECT COALESCE(max(%I), 0) FROM %I.%I) + 1, false);',
  format('%I.%I', n.nspname, s.relname), a.attname, n.nspname, t.relname)
FROM pg_class s
JOIN pg_depend d ON d.objid = s.oid AND d.deptype = 'a'
JOIN pg_class t ON t.oid = d.refobjid
JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = d.refobjsubid
JOIN pg_namespace n ON n.oid = t.relnamespace
WHERE s.relkind = 'S' AND n.nspname NOT IN ('pg_catalog', 'information_schema');")

echo "$GEN"
echo "$GEN" | psql "$DSN" -v ON_ERROR_STOP=1
echo "sequences rebased"
