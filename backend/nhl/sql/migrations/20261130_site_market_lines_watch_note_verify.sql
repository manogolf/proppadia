-- Read-only check. Run in the Supabase SQL editor after 20261130_site_market_lines_watch_note.sql.
-- Every row must read ok = true.
WITH t AS (SELECT to_regclass('nhl.site_market_lines') AS rel)
SELECT 1 AS n, 'watch_note column exists (text, nullable)' AS check_name,
       EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = t.rel AND a.attname = 'watch_note'
                AND a.atttypid = 'text'::regtype AND NOT a.attnotnull AND NOT a.attisdropped) AS ok FROM t
UNION ALL SELECT 2, 'allowed values are checked',
       EXISTS (SELECT 1 FROM pg_constraint c WHERE c.conrelid = t.rel AND c.conname = 'site_market_lines_watch_note'
                AND c.convalidated) FROM t
UNION ALL SELECT 3, 'row-level security still on, six policies',
       (SELECT c.relrowsecurity FROM pg_class c WHERE c.oid = t.rel)
       AND (SELECT count(*) FROM pg_policies WHERE schemaname = 'nhl' AND tablename = 'site_market_lines') = 6 FROM t
UNION ALL SELECT 4, 'API can read, cannot write',
       has_table_privilege('proppadia_api_login', rel, 'SELECT')
       AND NOT has_table_privilege('proppadia_api_login', rel, 'INSERT,UPDATE,DELETE,TRUNCATE') FROM t
ORDER BY n;
