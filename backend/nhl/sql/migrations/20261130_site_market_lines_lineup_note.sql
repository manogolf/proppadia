-- Prepared 2026-11-30; applied and verified 2026-12-01 by the operator in the Supabase SQL editor.
-- P2.71: two more allowed values for nhl.site_market_lines.watch_note. Changes no row, grant or policy.
BEGIN;

SET LOCAL lock_timeout = '5s';

ALTER TABLE nhl.site_market_lines
    DROP CONSTRAINT site_market_lines_watch_note,
    ADD CONSTRAINT site_market_lines_watch_note CHECK (watch_note IN (
        'LISTED_OUT', 'MAY_NOT_PLAY',
        'SKIP_ROLE_CHANGE', 'UNEXPLAINED_GAP', 'ROLE_MODEL_BEHIND', 'ROLE_MODEL_AHEAD', 'ROLE_MIXED'));

COMMIT;
