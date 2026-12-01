-- Rollback for 20261130_site_market_lines_lineup_note.sql. Operator runs it in the Supabase SQL editor.
-- Stops with an error, changing nothing, if any row holds a new value (the old check fails).
BEGIN;

SET LOCAL lock_timeout = '5s';

ALTER TABLE nhl.site_market_lines
    DROP CONSTRAINT site_market_lines_watch_note,
    ADD CONSTRAINT site_market_lines_watch_note CHECK (watch_note IN (
        'SKIP_ROLE_CHANGE', 'UNEXPLAINED_GAP', 'ROLE_MODEL_BEHIND', 'ROLE_MODEL_AHEAD', 'ROLE_MIXED'));

COMMIT;
