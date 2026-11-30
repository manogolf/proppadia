-- Prepared 2026-11-30; NOT APPLIED. Operator runs it in the Supabase SQL editor.
-- P2.69: one nullable column on nhl.site_market_lines for the input watch's reason.
-- Changes no existing row, grant or policy.
BEGIN;

SET LOCAL lock_timeout = '5s';

ALTER TABLE nhl.site_market_lines
    ADD COLUMN watch_note text,
    ADD CONSTRAINT site_market_lines_watch_note CHECK (watch_note IN (
        'SKIP_ROLE_CHANGE', 'UNEXPLAINED_GAP', 'ROLE_MODEL_BEHIND', 'ROLE_MODEL_AHEAD', 'ROLE_MIXED'));

COMMIT;
