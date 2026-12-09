-- Tables that would be replicated by the migration publication but have no primary key.
-- Logical replication needs a PK (or REPLICA IDENTITY FULL) for UPDATE/DELETE to replicate.
-- Run against the SOURCE (us-east-1) database before CREATE PUBLICATION.
-- Any rows returned must be fixed (add a PK, or ALTER TABLE ... REPLICA IDENTITY FULL).
SELECT n.nspname AS schema, c.relname AS table_name
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind = 'r'
  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
  AND NOT EXISTS (
    SELECT 1 FROM pg_index i
    WHERE i.indrelid = c.oid AND i.indisprimary
  )
ORDER BY 1, 2;
