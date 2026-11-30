-- Prepared 2026-11-30; NOT APPLIED. Operator runs it in the Supabase SQL editor.
-- P2.69 step 1: nhl.site_market_lines, the NHL model and market rows the site shows.
-- Plan: docs/operations/nhl_site_market_publish_plan_2026-11-30.md.
--
-- Creates one new table and its permissions. Changes no existing table, role or
-- membership, and loads no data:
--   * proppadia_nhl_ops_writer (daily run): SELECT, INSERT, UPDATE, DELETE, and the
--     writes only while the game has not started (row-level security, below);
--   * proppadia_api (hosted API) and proppadia_research_ro: SELECT only;
--   * nobody else.
-- All in one transaction: any failed check leaves the database as it was.
BEGIN;

SET LOCAL lock_timeout = '5s';

DO $preflight$
DECLARE
    v_name text;
BEGIN
    IF pg_catalog.to_regclass('nhl.site_market_lines') IS NOT NULL THEN
        RAISE EXCEPTION 'nhl.site_market_lines already exists';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_attribute a
         WHERE a.attrelid = pg_catalog.to_regclass('nhl.games') AND a.attname = 'start_time_utc'
           AND a.atttypid = 'timestamptz'::pg_catalog.regtype AND NOT a.attisdropped
    ) THEN
        RAISE EXCEPTION 'nhl.games.start_time_utc (timestamptz) is missing';
    END IF;
    FOREACH v_name IN ARRAY ARRAY['proppadia_nhl_ops_writer', 'proppadia_api', 'proppadia_research_ro'] LOOP
        IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles
                        WHERE rolname = v_name AND NOT rolcanlogin AND NOT rolsuper AND NOT rolbypassrls) THEN
            RAISE EXCEPTION 'permission group is missing or unsafe: %', v_name;
        END IF;
    END LOOP;
    IF NOT pg_catalog.has_table_privilege('proppadia_nhl_ops_writer', 'nhl.games', 'SELECT') THEN
        RAISE EXCEPTION 'proppadia_nhl_ops_writer cannot read nhl.games';
    END IF;
END
$preflight$;

CREATE TABLE nhl.site_market_lines (
    game_id            bigint           NOT NULL,
    player_id          bigint           NOT NULL,
    prop               text             NOT NULL,
    line               numeric(4,1)     NOT NULL,
    slate_date         date             NOT NULL,
    team_id            bigint,
    model_p_over       double precision NOT NULL,
    model_version      text             NOT NULL,
    market_p_over      double precision NOT NULL,
    market_books       integer          NOT NULL,
    best_over_decimal  numeric(10,4),
    best_over_book     text,
    best_under_decimal numeric(10,4),
    best_under_book    text,
    predicted_at       timestamptz      NOT NULL,
    odds_observed_at   timestamptz      NOT NULL,
    run_id             text             NOT NULL,
    published_at       timestamptz      NOT NULL DEFAULT pg_catalog.now(),
    CONSTRAINT site_market_lines_pkey PRIMARY KEY (game_id, player_id, prop, line),
    CONSTRAINT site_market_lines_prop CHECK (prop IN ('shots_on_goal', 'player_points')),
    CONSTRAINT site_market_lines_line CHECK (line > 0),
    CONSTRAINT site_market_lines_model_p CHECK (model_p_over > 0 AND model_p_over < 1),
    CONSTRAINT site_market_lines_market_p CHECK (market_p_over > 0 AND market_p_over < 1),
    CONSTRAINT site_market_lines_books CHECK (market_books >= 1),
    CONSTRAINT site_market_lines_over_price CHECK (
        (best_over_decimal IS NULL) = (best_over_book IS NULL)
        AND (best_over_decimal IS NULL OR best_over_decimal > 1)),
    CONSTRAINT site_market_lines_under_price CHECK (
        (best_under_decimal IS NULL) = (best_under_book IS NULL)
        AND (best_under_decimal IS NULL OR best_under_decimal > 1))
);

CREATE INDEX site_market_lines_slate_date_idx ON nhl.site_market_lines (slate_date);

COMMENT ON TABLE nhl.site_market_lines IS
    'NHL model and market rows shown on the site (P2.69). Two-sided lines only. Each game''s rows are the last published before its start.';

REVOKE ALL ON nhl.site_market_lines FROM PUBLIC, anon, authenticated, service_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON nhl.site_market_lines TO proppadia_nhl_ops_writer;
GRANT SELECT ON nhl.site_market_lines TO proppadia_api, proppadia_research_ro;

ALTER TABLE nhl.site_market_lines ENABLE ROW LEVEL SECURITY;

CREATE POLICY proppadia_api_select ON nhl.site_market_lines
    FOR SELECT TO proppadia_api USING (true);
CREATE POLICY proppadia_research_select ON nhl.site_market_lines
    FOR SELECT TO proppadia_research_ro USING (true);
CREATE POLICY proppadia_nhl_ops_select ON nhl.site_market_lines
    FOR SELECT TO proppadia_nhl_ops_writer USING (true);

-- A row can be written only while its game has a known start that has not passed.
CREATE POLICY proppadia_nhl_ops_insert ON nhl.site_market_lines
    FOR INSERT TO proppadia_nhl_ops_writer
    WITH CHECK (EXISTS (SELECT 1 FROM nhl.games g
                         WHERE g.game_id = site_market_lines.game_id
                           AND g.start_time_utc > pg_catalog.statement_timestamp()));
CREATE POLICY proppadia_nhl_ops_update ON nhl.site_market_lines
    FOR UPDATE TO proppadia_nhl_ops_writer
    USING (EXISTS (SELECT 1 FROM nhl.games g
                    WHERE g.game_id = site_market_lines.game_id
                      AND g.start_time_utc > pg_catalog.statement_timestamp()))
    WITH CHECK (EXISTS (SELECT 1 FROM nhl.games g
                         WHERE g.game_id = site_market_lines.game_id
                           AND g.start_time_utc > pg_catalog.statement_timestamp()));
CREATE POLICY proppadia_nhl_ops_delete ON nhl.site_market_lines
    FOR DELETE TO proppadia_nhl_ops_writer
    USING (EXISTS (SELECT 1 FROM nhl.games g
                    WHERE g.game_id = site_market_lines.game_id
                      AND g.start_time_utc > pg_catalog.statement_timestamp()));

DO $postcheck$
DECLARE
    v_role text;
    v_priv text;
BEGIN
    FOREACH v_role IN ARRAY ARRAY['proppadia_api', 'proppadia_research_ro', 'anon', 'authenticated',
                                  'proppadia_nhl_ingest', 'proppadia_nhl_source_correction'] LOOP
        FOREACH v_priv IN ARRAY ARRAY['INSERT', 'UPDATE', 'DELETE', 'TRUNCATE'] LOOP
            IF pg_catalog.has_table_privilege(v_role, 'nhl.site_market_lines', v_priv) THEN
                RAISE EXCEPTION '% must not have % on nhl.site_market_lines', v_role, v_priv;
            END IF;
        END LOOP;
    END LOOP;
    IF pg_catalog.has_table_privilege('anon', 'nhl.site_market_lines', 'SELECT')
       OR pg_catalog.has_table_privilege('authenticated', 'nhl.site_market_lines', 'SELECT')
       OR pg_catalog.has_table_privilege('proppadia_nhl_ops_writer', 'nhl.site_market_lines', 'TRUNCATE') THEN
        RAISE EXCEPTION 'nhl.site_market_lines has a privilege outside its contract';
    END IF;
    IF (SELECT count(*) FROM pg_catalog.pg_policies
         WHERE schemaname = 'nhl' AND tablename = 'site_market_lines') <> 6 THEN
        RAISE EXCEPTION 'nhl.site_market_lines must have exactly six policies';
    END IF;
END
$postcheck$;

COMMIT;
