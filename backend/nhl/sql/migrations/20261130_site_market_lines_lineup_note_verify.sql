-- Read-only check. Run in the Supabase SQL editor after 20261130_site_market_lines_lineup_note.sql.
-- Every row must read ok = true.
WITH c AS (SELECT pg_get_constraintdef(oid) AS def, convalidated FROM pg_constraint
           WHERE conrelid = to_regclass('nhl.site_market_lines') AND conname = 'site_market_lines_watch_note')
SELECT 1 AS n, 'one validated constraint' AS check_name, (SELECT count(*) = 1 AND bool_and(convalidated) FROM c) AS ok
UNION ALL SELECT 2, 'new values allowed',
       EXISTS (SELECT 1 FROM c WHERE def LIKE '%LISTED_OUT%' AND def LIKE '%MAY_NOT_PLAY%')
UNION ALL SELECT 3, 'old values kept',
       EXISTS (SELECT 1 FROM c WHERE def LIKE '%SKIP_ROLE_CHANGE%' AND def LIKE '%UNEXPLAINED_GAP%'
               AND def LIKE '%ROLE_MODEL_BEHIND%' AND def LIKE '%ROLE_MODEL_AHEAD%' AND def LIKE '%ROLE_MIXED%')
UNION ALL SELECT 4, 'row-level security still on, six policies',
       (SELECT relrowsecurity FROM pg_class WHERE oid = to_regclass('nhl.site_market_lines'))
       AND (SELECT count(*) FROM pg_policies WHERE schemaname = 'nhl' AND tablename = 'site_market_lines') = 6
ORDER BY n;
