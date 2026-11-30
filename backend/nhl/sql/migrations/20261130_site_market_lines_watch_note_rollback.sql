-- Rollback for 20261130_site_market_lines_watch_note.sql. Operator runs it in the Supabase SQL editor.
-- Stops with an error, changing nothing, if any row holds a note.
BEGIN;

SET LOCAL lock_timeout = '5s';
LOCK TABLE nhl.site_market_lines IN ACCESS EXCLUSIVE MODE;

DO $rollback$
BEGIN
    IF EXISTS (SELECT 1 FROM nhl.site_market_lines WHERE watch_note IS NOT NULL) THEN
        RAISE EXCEPTION 'nhl.site_market_lines has watch notes; column not dropped';
    END IF;
END
$rollback$;

ALTER TABLE nhl.site_market_lines DROP COLUMN watch_note;

COMMIT;
