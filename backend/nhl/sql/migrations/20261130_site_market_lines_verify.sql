-- Read-only check. Run in the Supabase SQL editor after 20261130_site_market_lines.sql.
-- Every row must read ok = true. Before the migration (or after the rollback) the first
-- row is false and the rest are false or null.
WITH t AS (SELECT to_regclass('nhl.site_market_lines') AS rel)
SELECT 1 AS n, 'table exists' AS check_name, rel IS NOT NULL AS ok FROM t
UNION ALL SELECT 2, 'no rows loaded and 18 columns',
       (SELECT count(*) FROM pg_attribute a WHERE a.attrelid = t.rel AND a.attnum > 0 AND NOT a.attisdropped) = 18
       AND (SELECT c.reltuples FROM pg_class c WHERE c.oid = t.rel) <= 0 FROM t
UNION ALL SELECT 3, 'row-level security on',
       (SELECT c.relrowsecurity FROM pg_class c WHERE c.oid = t.rel) FROM t
UNION ALL SELECT 4, 'six policies',
       (SELECT count(*) FROM pg_policies WHERE schemaname = 'nhl' AND tablename = 'site_market_lines') = 6 FROM t
UNION ALL SELECT 5, 'daily run can read and write',
       has_table_privilege('proppadia_nhl_operations_login', rel, 'SELECT')
       AND has_table_privilege('proppadia_nhl_operations_login', rel, 'INSERT')
       AND has_table_privilege('proppadia_nhl_operations_login', rel, 'UPDATE')
       AND has_table_privilege('proppadia_nhl_operations_login', rel, 'DELETE') FROM t
UNION ALL SELECT 6, 'daily run cannot truncate',
       NOT has_table_privilege('proppadia_nhl_operations_login', rel, 'TRUNCATE') FROM t
UNION ALL SELECT 7, 'API can read, cannot write',
       has_table_privilege('proppadia_api_login', rel, 'SELECT')
       AND NOT has_table_privilege('proppadia_api_login', rel, 'INSERT,UPDATE,DELETE,TRUNCATE') FROM t
UNION ALL SELECT 8, 'research can read, cannot write',
       has_table_privilege('proppadia_nhl_research_login', rel, 'SELECT')
       AND NOT has_table_privilege('proppadia_nhl_research_login', rel, 'INSERT,UPDATE,DELETE,TRUNCATE') FROM t
UNION ALL SELECT 9, 'public roles have nothing',
       NOT has_table_privilege('anon', rel, 'SELECT,INSERT,UPDATE,DELETE,TRUNCATE')
       AND NOT has_table_privilege('authenticated', rel, 'SELECT,INSERT,UPDATE,DELETE,TRUNCATE') FROM t
ORDER BY n;
