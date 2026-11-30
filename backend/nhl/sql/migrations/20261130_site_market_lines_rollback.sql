-- Rollback for 20261130_site_market_lines.sql. Operator runs it in the Supabase SQL editor.
-- Drops the table only while it is empty. If it holds rows this stops with an error and
-- changes nothing; the operator then decides what to do with them.
BEGIN;

SET LOCAL lock_timeout = '5s';

DO $rollback$
DECLARE
    v_filled boolean;
BEGIN
    IF pg_catalog.to_regclass('nhl.site_market_lines') IS NULL THEN
        RAISE NOTICE 'nhl.site_market_lines does not exist; nothing to do';
        RETURN;
    END IF;
    LOCK TABLE nhl.site_market_lines IN ACCESS EXCLUSIVE MODE;
    EXECUTE 'SELECT EXISTS (SELECT 1 FROM nhl.site_market_lines)' INTO v_filled;
    IF v_filled THEN
        RAISE EXCEPTION 'nhl.site_market_lines has rows; not dropped';
    END IF;
    DROP TABLE nhl.site_market_lines;
END
$rollback$;

COMMIT;
