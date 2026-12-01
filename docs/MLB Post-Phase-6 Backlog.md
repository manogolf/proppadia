# MLB Post-Phase-6 Backlog

Plan date: February 16, 2026  
Scope: work after Phase 6 readiness gates are green, before and during MLB preseason/opening day.

## Current Baseline

- Phase 6.1: complete
- Phase 6.2: pending (intentional; scheduler cutover deferred)
- Phase 6.3: complete
- Season readiness gates: passing
- Offseason behavior: stable and documented

## Priorities

1. Preserve correctness at season start.
2. Keep operator control simple and reversible.
3. Improve prediction quality/coverage with measurable outcomes.
4. Avoid broad refactors during preseason execution window.

## Priority 1: Opening Day Safety (Must-Have)

### P1.1 In-season scheduler cutover execution (Phase 6.2)

Use the existing local Mac cadence plan as-is; execute close to Opening Day.
This is a local scheduler cutover only. GitHub-hosted cron automation is
retired and is not a cutover target.

Acceptance:
- `make season-cutover-ready` passes after schedule flip.
- `make season-activation-status-strict SEASON_HISTORY_MAX_AGE_HOURS=12` passes.

### P1.2 Preseason cleanup decision + execution

Dry-run first, apply only if preseason rows should be removed.

Commands:
- `make mlb-preseason-cleanup MLB_PRESEASON_FROM_DATE=YYYY-MM-DD MLB_PRESEASON_TO_DATE=YYYY-MM-DD`
- apply command printed by dry-run output.

Acceptance:
- dry-run counts reviewed and logged
- apply decision documented (applied or intentionally skipped)

### P1.3 Regular-season write lock enabled

Use regular-season-only filter for stat-derived generation.

Command:
- `make mlb-season-mode-lock`

Acceptance:
- smoke path passes with `MLB_SEASON_REQUIRE_REGULAR=1`
- daily cadence uses lock at/after cutover

## Priority 2: Data Quality and Coverage (High Value)

### P2.1 Prop coverage thresholds for core MLB prop set

Define and enforce minimum graded volume for key prop types in rolling windows.

Status: complete (February 16, 2026). Core strict commands are now available via
`make mlb-prop-coverage-core` and `make mlb-pipeline-check-core`.

Initial core set (12):
- `hits`
- `total_bases`
- `hits_runs_rbis`
- `runs_rbis`
- `rbis`
- `runs_scored`
- `strikeouts_batting`
- `walks`
- `singles`
- `doubles`
- `strikeouts_pitching`
- `outs_recorded`

Acceptance:
- `make mlb-prop-coverage ...` thresholds agreed and documented
- thresholds wired into daily/weekly gate lane

### P2.2 Prediction gate representativeness

Expand gate from single-prop probe (`hits`) to a small diversified probe set (e.g. `hits,total_bases,strikeouts_batting`).

Status: complete (February 16, 2026). Multi-prop defaults are now used in pipeline/gate
scripts and failures expose degraded prop lanes in output payloads.

Acceptance:
- `make mlb-pipeline-check-json` uses multi-prop probe in operator profile
- failures indicate which prop lane degraded

### P2.3 Preseason vs regular season segmentation report

Report separated quality metrics by game type/window to prevent conflating preseason behavior with regular season.

Status: complete (February 16, 2026). Added repeatable segmented report command:
`make mlb-prediction-quality-segmented`.

Acceptance:
- one repeatable report command
- output included in runbook for preseason monitoring

## Priority 3: Modeling Iteration Readiness (Planned, Controlled)

### P3.1 Retrain prerequisites checklist

Lock prerequisites before any retrain:
- data freshness
- prop coverage
- grading completeness
- baseline comparison availability

Status: complete (February 16, 2026). Added checklist doc plus bundled command:
`make mlb-retrain-prereq-check`.

Acceptance:
- one checklist document + one command bundle

### P3.2 Candidate model evaluation lane

Run candidate-vs-baseline comparison on fixed holdout windows.

Status: complete (February 16, 2026). Added command and documented promotion rule:
`make mlb-candidate-eval`.

Acceptance:
- pass/fail metric thresholds agreed
- promotion rule documented

## Priority 4: UX and Operator Signal (Only After P1/P2)

### P4.1 Minimal Ops signal additions (high signal only)

Surface only:
- latest pipeline status
- latest baseline age
- freshness flags
- one-click runbook links

Status: complete (February 16, 2026). `ops-operator-summary` and compact JSON now
include minimal signal block plus runbook links without expanding log noise.

Acceptance:
- no noisy raw logs added
- operator panel remains concise

### P4.2 MLB players surface refinements

Continue incremental UX polish where it affects watchlist and prediction workflows.

Status: complete (February 16, 2026). Delivered targeted mapping/surface hardening:
- fixed resolver edge case where name+team lookups could miss players when team was stored as numeric id text (e.g., `119`) while input used abbreviation (e.g., `LAD`)
- added player search fallback from `model_training_props` with dedupe against `player_ids`
- aligned legacy `/api/players` alias to MLB-scoped directory path to avoid cross-sport bleed

Acceptance:
- no regressions on core navigation/actions
- known team/player mapping edge cases tracked and reduced

## Execution Order (Recommended)

1. Complete P1.1/P1.2/P1.3 during preseason window.
2. Implement P2.1 then P2.2.
3. Add P2.3 reporting.
4. Prepare P3.1 checklist before retrain decisions.
5. Defer P4 unless P1/P2 are stable.

## Next Slice (Immediate)

Execution hold until preseason cutover window.

Status: active (February 16, 2026). Player-surface stabilization is complete; no further
proactive long-tail edge-case expansion is planned unless incident-driven.

Proposed deliverable:
- Resume Phase 6.2 execution near preseason/opening-day window.
- Keep current player-surface regression bundle as maintenance baseline:
  `make mlb-player-surface-checks`.

## Deferred Documentation Maintenance

### MLB/Repository documentation audit cleanup

- Priority: **DEFERRED** — this does not block daily operations or database
  isolation work.
- `make docs-make-target-audit` reports two unknown Make target references in
  pre-existing documentation. They were discovered while completing AGENTS.md
  commit `639d08b8`.
- Later documentation-maintenance task: verify and correct these references;
  do not treat them as current executable targets:
  - `docs/Prod12 Automation Runbook.md:870` refers to target
    `retrain/recompute` in the weekly-run hard-fail instruction
    (`MLB_WEEKLY_RETRAIN_CADENCE_REQUIRED=1`).
  - `docs/contracts/mlb_2026_game_phase_sidecar_design_v1/IMPLEMENTATION_SEQUENCE.md:33`
    refers to target `stat-derived` in the regular-selection
    positive-membership-only instruction.

## Restricted Database Writer Migration

This section tracks MLB work only. Existing database routes remain in place
until each writer has passed its own bounded validation. A completed local
writer validation does not authorize a hosted cutover or a different writer.

### P1.1 Finish staged restricted-ingest cutover for ordinary writers

- Status: **ACTIVE — bounded writer paths validated; recurring local routing
  and natural new-row coverage remain open**. The local roster refresh was
  validated through restricted ingest. The stat-derived path completed one
  bounded normal invocation through the restricted login on 2026-10-17, with
  populated-row behavior and date-wide synchronization verified. A natural
  source/training INSERT or protected NULL fill remains unvalidated. Separately,
  current installed daily wrapper opts in only at the roster and inline BvP
  writer processes. Its byte-identical maintained source is tracked at
  `bin/proppadia_mlb_refresh_daily.sh`; the existing LaunchAgent continues to
  execute `/Users/jerrystrain/bin/proppadia_mlb_refresh_daily.sh`. The legacy
  bootstrap block in the Prod12 runbook is explicitly marked unsafe for
  wholesale replacement and records the install/recovery and drift-check
  procedure. The tracked Make target routes only the stat-derived writer child;
  its validation child and manual/backfill targets remain unchanged. The
  configured `SUPABASE_DB_URL` currently authenticates as `postgres`. The
  natural daily run must still verify the effective writer identities and the
  first natural stat-derived INSERT/protected NULL fill.
- Stat-derived evidence:
  `docs/operations/mlb_stat_derived_restricted_writer_readiness_2026-10-17.md`
  and `artifacts/ops/mlb_stat_derived_restricted_validation_2026-10-17/`.
- Hosted roster routing assessment (historical; superseded by retirement):
  `docs/operations/mlb_hosted_roster_restricted_routing_assessment_2026-10-17.md`.
- References: `docs/contracts/database_write_isolation_plan.md`;
  `docs/contracts/mlb_restricted_writer_access_contract_v1.md`.
- Completion: validate each ordinary writer separately on the next natural
  run, recording the effective session identity, protected function/result
  evidence, and durable row counts. Keep existing routing for unrelated
  consumers; do not apply a blanket alias or scheduler change.

### P1.2 One bounded restricted BvP/PvB live validation

- Status: **OPEN — committed write and production research read grant verified;
  ordinary due-date run pending**.
  On 2026-10-17 the authorized BvP-only recovery acquired one official game and
  committed 286 rows through the restricted fixed function. An approved,
  read-only owner snapshot matched all 286 journaled keys and feature hashes
  with zero conflicts, and the historical BvP fingerprint was unchanged. The
  fixed-function result, retained source identity and request journal, plus the
  independent snapshot are sufficient to certify that bounded committed write
  retrospectively. The adapter's original run remains recorded as failed after
  commit because its post-write verifier used the restricted login, which
  cannot SELECT the target table. The first attempt stopped before database
  access after normal schedule retries failed DNS resolution. No owner-level
  writer fallback or rollback was used.
- The adapter now routes only its post-commit readback through the existing
  command-scoped `MLB_MONEYLINE_AUDIT_DATABASE_URL`, validates that the session
  is `proppadia_mlb_research_login`, and reports unavailable readback separately
  from a committed writer result. Its verifier needs SELECT on eight columns
  from `mlb.prop_features_precomputed`. A fail-closed, column-only migration
  and paired rollback are prepared at
  `backend/mlb/sql/migrations/20261017_mlb_bvp_research_read.sql` and
  `20261017_mlb_bvp_research_read_rollback.sql`; they grant no SELECT to
  restricted ingest. On 2026-10-17 the exact migration was applied to the
  independently identified production project after all guarded read-only
  checks passed. PostgreSQL 15.8 catalog checks confirmed the eight column
  grants on the existing research group, no table-wide SELECT, no access to
  `lineup_slot` or `mlb.player_stats`, no direct DML/TRUNCATE privileges, and
  no SELECT for `proppadia_mlb_ingest`. The existing research login read all
  286 retained target-date rows; all eight selected fields matched the retained
  post-commit snapshot, including the BvP feature values. Execution and
  permission evidence is recorded in
  `docs/operations/mlb_bvp_research_read_production_deployment_2026-10-17.md`.
- References: `backend/mlb/config/bvp_inline_acquisition_v1.json`, commits
  `ce4f2581` and `9ddbf780`, and local evidence under
  `artifacts/ops/bvp_inline_v1/validation/2026-10-17/` and
  `artifacts/ops/bvp_inline_v1/runs/2026-10-17/` (including
  `attempt_receipt.json`, the failed run results, and sanitized logs).
- Completion: record a successful ordinary due-date BvP/PvB run with the
  required restricted session identity, certified
  source and request journal, fixed-function count, committed transaction, and
  before/after row and historical-value checks. The existing 286-row write is
  already retrospectively certified; no rerun is needed for that certification.
  This does not authorize a general production cutover.

### P1.3 Assess stat-derived and date-wide training synchronization

- Status: **COMPLETE — populated-row path and date-wide synchronization
  validated; natural INSERT/NULL-fill coverage remains pending**.
- References: `docs/contracts/database_write_isolation_plan.md` and
  `docs/contracts/mlb_2026_game_phase_sidecar_design_v1/`; findings are in
  `docs/operations/mlb_stat_derived_restricted_writer_readiness_2026-10-17.md`.
- Production evidence in the readiness record confirms the restricted
  login/group identity, role gate, six-column streak read, fixed-function
  execution, RLS policies, and direct-write boundaries. The bounded normal
  writer invocation exercised already populated rows and verified the
  whole-date derived/training synchronization without changing captured
  fingerprints. It did not produce a source/training INSERT or protected
  NULL-fill, which remains the only data-write coverage gap for this path.
- Do not force a historical or artificial row to manufacture this case. Record
  the first naturally occurring INSERT/NULL-fill on an ordinary due-date run,
  with restricted identity, committed counts, and protected-value checks.

### P1.4 Route daily `today_*` materialized-view refresh through a narrow capability

- Status: **RESTRICTED REFRESH FUNCTION DEPLOYED; TRACKED WRAPPER INSTALLED**.
- Before integration, the installed wrapper refreshed `mlb.today_market_snapshot`,
  `mlb.today_market_timing_signal`, `mlb.today_player_context`, then
  `mlb.today_workspace_mlb`, using `SUPABASE_DB_URL`. The installed tracked
  wrapper now routes this block through the restricted function. Production
  PostgreSQL is 15.8. All four materialized views are owned by `postgres`; their ACLs grant
  privileges only to that owner. The restricted login is only a member of
  `proppadia_mlb_ingest`, which is not the owner and cannot assume `postgres`.
  PostgreSQL 15 requires materialized-view ownership for refresh; there is no
  narrow `GRANT REFRESH` privilege. PostgreSQL 17 and later have a `MAINTAIN`
  privilege, but that does not apply to this production server.
- There was no existing routine mentioning these views that could refresh them.
  The restricted login cannot assume `postgres`; it can switch to its existing
  `proppadia_mlb_ingest` group. The four views each have a valid,
  nonpartial unique index, so `REFRESH ... CONCURRENTLY` is supported while
  preserving reader access. The current plain refresh may block reads while it
  replaces contents.
- Dependencies are derived workspace relations: the market snapshot and
  timing signal read `today_odds_book_rows` and `today_slate_rows`; player
  context reads `model_training_props` and `today_slate_rows`; the final
  `today_workspace_mlb` reads the first three materialized views. The `/mlb/today`
  repository reads the final workspace. Refresh replaces only these derived
  caches; it does not issue writes to the source, training, or outcome tables.
- Assessment record:
  `docs/operations/mlb_today_materialized_view_restricted_refresh_assessment_2026-10-17.md`.
- Prepared implementation: owner-controlled `SECURITY DEFINER` routine with
  four fixed schema-qualified concurrent refresh statements, pinned
  `search_path`, no caller-supplied target, PUBLIC execution revoked, and
  EXECUTE granted only to `proppadia_mlb_ingest`. Migration preflight checks
  PostgreSQL 15+, role existence, current ownership of all targets, and a valid
  ready non-partial unique index per target. Paired rollback only drops this
  function. Files:
  `backend/mlb/sql/migrations/20261017_mlb_today_workspace_restricted_refresh.sql`
  and `_rollback.sql`.
- Production deployment: the reviewed migration was applied on 2026-10-17 to
  project `cnwwhhmpashijqbspvhf`, database `postgres`, PostgreSQL 15.8, as
  `postgres`. All four guarded targets were still `postgres`-owned materialized
  views with valid, ready, nonpartial unique indexes. The existing
  `proppadia_mlb_ingest` group and login membership matched the reviewed
  assumptions. The function has the fixed `pg_catalog, pg_temp` search path and
  four-view body, revokes PUBLIC execution, and grants EXECUTE only to the
  ingest group. Receipt:
  `docs/operations/mlb_today_materialized_view_restricted_refresh_deployment_receipt_2026-10-17.json`.
  No production refresh was run. The restricted login is `NOINHERIT` and lacks
  schema USAGE and inherited function EXECUTE; the future one-connection wrapper
  command must explicitly `SET ROLE proppadia_mlb_ingest` before calling the
  routine. After the role switch, the group has schema USAGE and function
  EXECUTE, while it still cannot assume view ownership.
- Isolated proof: the exact migration passed against disposable fixture objects
  in the verified preview project on PostgreSQL 15.19. Restricted execution
  refreshed the four views in order. Direct refresh, view alteration, routine
  replacement, and direct refresh of an arbitrary fixture target were denied;
  no caller target argument exists. A missing final view raised `42P01` and
  rolled back earlier refreshes in the call. Ordinary refresh blocked a second
  session SELECT under `AccessExclusiveLock`; concurrent refresh allowed it.
  Fixture cleanup verified no schema or role residue. Three tiny-fixture timing
  samples were 0.087 seconds ordinary and 0.0285 seconds concurrent medians;
  they do not establish production speed. Concurrent refresh is selected for
  reader availability, with production duration still unmeasured.
- Evidence and runner:
  `docs/operations/mlb_today_materialized_view_restricted_refresh_assessment_2026-10-17.md`
  and `backend/mlb/tests/run_today_mv_refresh_preview.py`.
- The tracked wrapper now makes only the process-scoped refresh call use
  `MLB_INGEST_DATABASE_URL` with `MLB_USE_RESTRICTED_INGEST=1` and execute
  `SET ROLE proppadia_mlb_ingest; SELECT mlb.refresh_today_workspace_views();`
  on that connection. The workspace-build condition, exit-status capture,
  logging, and best-effort continuation remain as before; there is no
  owner-level fallback. Focused offline routing checks cover the scoped opt-in,
  restricted URL, role switch, failure status, and fallback absence. The exact
  copy/hash verification procedure is documented in the Prod12 runbook. The
  installed executable now matches the tracked source; installation evidence
  is preserved in
  `docs/operations/mlb_today_materialized_view_restricted_refresh_installation_receipt_2026-10-17.json`.
- Remaining completion criteria: preserve the four-view order and existing
  staging build, then verify routine identity, natural-run refresh,
  unchanged source/outcome fingerprints, downstream `/mlb/today` reads, and actual
  production duration. Keep this separate from first integrated restricted
  writer validation and the 16:30 PT run. No production refresh, database
  write, object, or schedule change was performed during installation.
- Natural-run verification for `local_daily_20261017T233005Z` (2026-10-17
  16:30 PT): the staging build failed because
  `backend/mlb/exports/odds_history/2026-10-17/mlb_slate_output.csv` was absent.
  The wrapper therefore did not call the refresh function; no `SET ROLE`,
  successful function call, four-view refresh, or downstream `/mlb/today`
  read is evidenced for this run. Keep natural refresh, order, identity,
  endpoint-read, source-fingerprint, and duration checks open.

### P2.1 Hosted GitHub roster migration

- Status: **RETIRED** — the owner retired GitHub-hosted MLB roster automation.
  The local Mac MLB pipeline is the operational authority; its roster refresh
  has been validated under restricted ingest. The hosted workflow is disabled
  on GitHub and removed from this local repository. Remote workflow deletion
  remains pending normal reviewed publication. No hosted roster credential
  provisioning, workflow change, or execution is required for cutover.
- Historical routing assessment:
  `docs/operations/mlb_hosted_roster_restricted_routing_assessment_2026-10-17.md`.
- The existing repository `SUPABASE_DB_URL` secret is left untouched. The
  retired workflow was its only GitHub workflow consumer in the inspected
  repository; this does not imply that local aliases or other GitHub secrets
  have changed.

### P2.2 Inventory owner-level database aliases and plan gradual replacement

- 2026-10-19 cross-reference: this item is step 3 of the owner-credential
  isolation plan in `docs/contracts/database_write_isolation_plan.md` (NHL
  backlog P1.5). Removing the owner login from `backend/.env` waits on the
  MLB readers and the materialized-view refresh route recorded here.
- 2026-10-19 step 3 progress (inventory:
  `docs/operations/mlb_owner_alias_inventory_2026-10-19.md`):
  - Routed: `build_mlb_predictions_wide.py` reads through the research login,
    scoped in `mlb-predictions-wide`. A bounded read through that login
    returned 4,949 player rows and starter counts.
  - Routed and active after the grant: slate output, book upload (both
    recipes), and the starter skill/workload LaunchAgent readers. The
    operator applied `backend/mlb/sql/migrations/20261019_mlb_research_daily_reader_read.sql`
    on 2026-10-19. A read-only check through the research login confirmed
    SELECT on `mlb.game_info (game_id, game_date, home_team_abbr,
    away_team_abbr)` and `mlb.player_stats.walks_allowed` and no write
    privileges. A natural run has not yet exercised these readers.
  - The today-view refresh row in the table below is stale. The fixed
    function route was deployed and installed on 2026-10-17 (see the item
    above). It has not run on a natural slate yet. The inventory compares it
    with a manual SQL-editor run; keeping the function is recommended.
  - Nine remaining daily readers: the operator applied
    `backend/mlb/sql/migrations/20261019_mlb_research_daily_check_read.sql`;
    all 69 research column grants were confirmed read-only. Their recipes now
    scope the research URL, and bounded research reads succeeded for each.
  - Writers: PA refresh, `mlb-stat-derived-backfill`, and
    `mlb-player-stats-recover-date` now run on the ingest login. Recovery
    inserts through `safe_upsert_player_stats` then `safe_fill_player_stats_pa`
    instead of a raw insert. Workspace staging uses the applied function
    `mlb.replace_today_workspace_staging()` (SECURITY DEFINER, EXECUTE only for
    the ingest group) from the tracked wrapper. Bounded no-write ingest checks
    passed for PA refresh and recovery; the staging function has not run yet.
  - Closed 2026-10-19: the tracked wrapper was installed after the production
    run. MLB refresh run 96 exited 0 on it, with every rerouted reader and PA
    refresh completing on its restricted login. The staging function passed a
    rolled-back ingest probe; it skips while no MLB model is qualified. The
    operator then removed the owner login from `backend/.env` (isolation
    plan step 4). The first MLB refresh without it is the next scheduled run.
  - Run 97 (2026-10-19, first without the owner login) exited 0 but several
    readers degraded silently. A full re-sweep routed them to the research
    login, and the wrapper now exports `MLB_RESEARCH_DATABASE_URL` for the
    run. The extra columns are prepared, not applied, in `backend/mlb/sql/migrations/20261019_mlb_research_daily_fallback_read.sql`; review
    `player_props.user_id`. The details are in the inventory section "Run 97
    silent fallbacks". The moneyline shadow lifecycle writer, which failed in
    run 97, now runs on the ingest login through its hook. Its column grants
    are in `backend/mlb/sql/migrations/20261019_mlb_moneyline_lifecycle_ingest_write.sql`.
  - Applied 2026-10-19: both SQL files (the research grant kept
    `player_props.user_id`). Read-only verification and bounded reads passed;
    see the inventory's "Applied state". Open: installing the tracked daily
    wrapper (run-wide research URL) and a natural run that writes through the
    lifecycle's ingest route.

- 2026-10-19 hosted API (isolation plan step 8): the Render API still used
  the owner login for its MLB reads and its `mlb.player_props` INSERT (POST
  `/api/props/add`). The rotation broke `/api/mlb/ping-db`.
  - Done 2026-10-19: the grant SQL was applied and the Render API now runs on
    `proppadia_api_login` (`/api/health` `db_route=API_LOGIN`). `DATABASE_URL`
    and `SUPABASE_DB_URL` were removed from Render. The route is
    `PROPPADIA_API_DATABASE_URL`, with its grant SQL. Inventory and Render
    cutover: `docs/operations/hosted_api_database_access_inventory_2026-10-19.md`.
  - Render must not set `MLB_USE_RESTRICTED_INGEST` or
    `MLB_RESEARCH_DATABASE_URL`.
  - Deferred: `commit_tokens._secret()` falls back to
    `SUPABASE_SERVICE_ROLE_KEY`, then to a hard-coded constant. Set
    `PROPPADIA_COMMIT_TOKEN_SECRET` on Render.

- Status: **SOURCE READ PERMISSIONS DEPLOYED — APPROVED DAILY READER ROUTING ACTIVE; natural-run checks remain open**.
- Inspection date: 2026-10-17. The configured `SUPABASE_DB_URL` connected as
  `session_user=current_user=postgres`. The restricted alias connected as
  `proppadia_mlb_ingest_login`; after the application's required `SET ROLE`,
  the effective identity was `proppadia_mlb_ingest`. The command-scoped
  `MLB_MONEYLINE_AUDIT_DATABASE_URL` connected as
  `proppadia_mlb_research_login`. No credential values were displayed.
- Production catalogs showed the restricted login is `LOGIN, NOINHERIT` and
  the ingest group is `NOLOGIN`; the login must explicitly assume the group.
  The deployed `safe_*` writer functions inspected are `SECURITY DEFINER`,
  owned by `postgres`, and executable by `proppadia_mlb_ingest` (not by the
  research login). The callers use `AS result_count` where the shared scalar
  helper requires that alias; the stat upsert and roster callers instead
  validate/read the one-column tuple or mapping shape. The four daily MLB
  materialized views are also owned by `postgres`.
- Active ordinary local consumers and classification:

  | Consumer | Database use | Current route / next compatible route |
  | --- | --- | --- |
  | `proppadia_mlb_refresh_daily.sh` → `mlb-roster-refresh-all` / `refresh_mlb_players_rosters.py` | Schedule/API acquisition; writes roster identities/status. | The daily wrapper now sets `MLB_USE_RESTRICTED_INGEST=1` only for this Make invocation; `MLB_INGEST_DATABASE_URL` and the roster script's restricted target/session assertions select and verify the ingest route. The restricted fixed roster functions are deployed and execute for the ingest group. |
  | Daily wrapper → `mlb_bvp_inline_daily_hook.sh` → `run_mlb_bvp_inline_daily` / `refresh_mlb_bvp_pvb.py` | Reads schedule/game metadata and writes recomputable BvP/PvB feature JSON. | The daily wrapper now sets the opt-in only on the inline hook process. `pg_connect()` selects `MLB_INGEST_DATABASE_URL`; the writer uses deployed `safe_upsert_prop_features_precomputed`. Post-commit verification uses its separate research alias and eight-column grant. |
  | Daily wrapper → `mlb-stat-derived-refresh` → `mlb-insert-stat-derived` / `insert_mlb_stat_derived.py` | Ordinary official acquisition; reads source/streak rows; writes source, game/identity, rolling derived, and training rows, including whole-date synchronization. | The refresh target sets the opt-in only on its writer submake; the subsequent validation child is unchanged. `pg_connect(require_streak_read=True)` selects the restricted URL and asserts the required read contract. Populated-row/date-wide behavior is validated; natural new-row/NULL-fill evidence remains open. |
  | Daily wrapper → four `REFRESH MATERIALIZED VIEW mlb.today_*` statements | Rebuilds the local daily market/context workspace after its file build. | Executed with `SUPABASE_DB_URL` as owner. Ingest and research roles are not a compatible direct refresh route; no approved fixed-function refresh interface was found. Treat as a separate owner-only operational maintenance dependency until a bounded, separately approved route is chosen. |
  | Local `dh-forward-capture` and `dh-forward-grade` launch-agent definitions | Retains public StatsAPI schedule/feed bytes and updates local immutable CSV/JSON ledgers. | No database URL or PostgreSQL client in either entrypoint/helper; not an owner-level dependency. `refresh_mlb_market_cache.py` is also provider/local-cache work, not a PostgreSQL consumer. |

- Read-only research/report dependencies and the deployed read contract were
  inspected on 2026-10-17 in production using a repeatable-read, read-only
  catalog transaction. No credential values were displayed. The following
  active daily, reconciliation, and research consumers currently resolve the
  generic owner aliases unless they use the dedicated moneyline route:

  | Consumer group | PostgreSQL relations and required columns | Classification / note |
  | --- | --- | --- |
  | Daily `mlb-daily-refresh` → `mlb-hits-environment-report` / `report_mlb_hits_environment.py` | `mlb.player_stats`: `game_date, game_id, team, hits, player_id, opponent, hits_allowed, outs_recorded, is_starter, position, earned_runs, strikeouts_pitching`; `mlb.player_derived_stats`: `player_id, game_id, d7_hits_allowed, d15_hits_allowed, d30_hits_allowed`; `mlb.player_ids`: `player_id, player_name, team, team_id`. | SELECT-only PostgreSQL access; writes local report and history artifacts. This is the recurring reporting dependency. |
  | Daily selector and reconciliation → `run_mlb_hits_lane_selector_daily.py` / `run_mlb_hits_lane_selector_report.py` | `mlb.player_derived_stats`: selector projection `player_id, game_id, game_date, team`, plus `d7_*`, `d15_*`, and `d30_*` for `hits, runs_scored, rbis, home_runs, singles, doubles, triples, walks, strikeouts_batting, stolen_bases, total_bases, hits_runs_rbis, runs_rbis, outs_recorded, strikeouts_pitching, walks_allowed, earned_runs, hits_allowed, at_bats` (61 columns total); `mlb.player_team_by_game`: `player_id, game_id, team_id`; `public.mlb_team_map`: `team_id, abbr`; `mlb.player_stats`: `player_id, game_date, position, at_bats`. | SELECT-only PostgreSQL access; emits local selector/reconciliation outputs. Both selector reads now use the same explicit 61-column projection. It covers every rolling-stat field in the frozen over-model feature file and under-model audit fallback; omits `id, is_home, created_at, updated_at, d7_plate_appearances, d15_plate_appearances, d30_plate_appearances`, which do not flow into selector scores or selection exports. |
  | Overlap role profile watch → `build_mlb_overlap_role_profile_watch.py` | `mlb.player_derived_stats`: `player_id, game_id, game_date, d7_plate_appearances, d15_plate_appearances, d30_plate_appearances, d15_at_bats`; `mlb.player_stats`: `player_id, game_date, position, at_bats`. | SELECT-only PostgreSQL access; writes local report artifacts. |
  | Hits recency, interaction, and feature parity research → `report_mlb_hits_recency_vs_baseline.py`, `report_mlb_hits_interaction_failure.py`, `audit_mlb_hits_feature_parity.py` | `mlb.model_training_props`: `game_date, game_id, player_id, prop_type, rolling_result_avg_7`; `mlb.player_derived_stats`: `player_id, game_id, game_date, d7_hits, d15_hits, d30_hits`; `mlb.prop_features_precomputed`: `player_id, game_id, game_date, prop_type, features, feature_set_tag, model_tag`. | SELECT-only queries and local diagnostic outputs. The current `prop_features_precomputed` grant already covers its required columns. |
  | Season-to-date outcome evidence → `assemble_mlb_hits05_2026_season_to_date_evidence_v1.py` | `mlb.player_stats`: `game_date, game_id, player_id, hits, plate_appearances`. | SELECT-only historical evidence extract; writes local evidence artifacts. |
  | Moneyline premise audit → `audit_mlb_moneyline_probability_region_premise_v1.py` | `mlb.public_game_moneyline_predictions`: `admission_status, away_team, away_win_probability, confidence_band, game_date, game_id, home_team, home_win_probability, model_hash, model_version, payload_sha256, predicted_winner, prediction_cutoff_utc, prediction_snapshot_class, prediction_timestamp_utc, scheduled_start_utc`; `mlb.public_game_moneyline_outcomes`: `game_date, game_id, model_version, official_away_runs, official_home_runs, official_winner, payload_sha256, prediction_correct, prediction_snapshot_class`. | SELECT-only and already routed through `MLB_MONEYLINE_AUDIT_DATABASE_URL`; its current column grants cover the query. Preserve this process-scoped route. |

- Genuine readers above execute PostgreSQL SELECTs only. Local files, reports,
  and generated artifacts are outside the database write boundary. Exclude
  `refresh_mlb_bvp_pvb.py`, `insert_mlb_stat_derived.py`, roster refresh,
  today-view refresh, historical repair/backfill/activation, and
  `player_stats_game_completeness.py` from the reader group: these perform
  database mutations or invoke write-capable routines in at least one supported
  mode. A dry-run option does not make a dual-mode repair program a read-only
  principal.
- Fresh production catalog inspection on 2026-10-17 found both
  `proppadia_mlb_research_login` and its inherited `proppadia_mlb_research_ro`
  group already have `NOBYPASSRLS`; the login is an inheriting member of the
  group. This differs from the earlier catalog snapshot, which reported
  `BYPASSRLS`; this assessment made no production changes. The group holds the
  existing column SELECT grants for `prop_features_precomputed` and both
  moneyline tables, inherited by the login. Those three relations have RLS
  disabled, so the Moneyline audit and BvP post-commit readback remain
  compatible without bypass. Neither role has SELECT or write grants on the
  newly inventoried source relations.
- Exact current RLS behavior with the non-bypass login: `player_stats` has only
  a permissive SELECT policy for `proppadia_mlb_ingest`, and
  `player_derived_stats` has ingest-only SELECT/INSERT/UPDATE policies; the
  research role matches none. `player_ids` and `public.mlb_team_map` have RLS
  enabled and no policies. After a future SELECT grant, reads of those four
  relations return no rows for research until a role-applicable SELECT policy
  is added. `model_training_props` has permissive SELECT policies for `PUBLIC`
  with `USING (true)` (plus an `anon` policy); after a SELECT grant the
  research role sees all rows. There is no existing row boundary to reuse.
  `player_team_by_game` and the moneyline/PFP tables have RLS disabled; `mlb`
  schema USAGE is present. No INSERT/UPDATE/DELETE grants were found on the
  inspected relations.
- Smallest practical plan: reuse the existing research login/group; both roles
  remain `NOBYPASSRLS`, and no new role or infrastructure is needed. The
  approved design accepts all-row visibility for `mlb.model_training_props`
  through SELECT on only `game_date, game_id, player_id, prop_type,`
  `rolling_result_avg_7`; its existing PUBLIC SELECT `USING (true)` policy
  remains unchanged. The prepared forward/rollback pair is
  `backend/mlb/sql/migrations/20261017_mlb_research_source_read.sql` and
  `backend/mlb/sql/migrations/20261017_mlb_research_source_read_rollback.sql`.
  It grants only the inventoried columns on six relations and adds research
  group SELECT `USING (true)` policies on `player_stats`,
  `player_derived_stats`, `player_ids`, and `public.mlb_team_map`. This gives
  the group all rows in those four relations. `player_team_by_game` has RLS
  disabled and needs no policy. Broader API-role policy cleanup remains a
  separately tracked P2.3 concern.
  The daily selector's two wildcard reads have been narrowed to the exact
  61-column projection above. Add a process-only `MLB_RESEARCH_DATABASE_URL`
  override to the shared reader connection path and use it only in the listed
  read-only commands; keep the BvP post-commit verification and moneyline audit
  on their existing dedicated research route. Do not change the generic
  `DATABASE_URL`/`SUPABASE_DB_URL` resolution or the installed wrapper.
- Verification before cutover: the exact migration and rollback passed the
  established isolated PostgreSQL preview. Under the fixture research login,
  all six intended relation reads succeeded, unrelated columns and direct
  INSERT/UPDATE/DELETE/TRUNCATE failed, and rollback removed only the new
  policies/grants while preserving the BvP read grant. The production catalog
  inspection confirmed the existing Moneyline (16 prediction plus 9 outcome
  columns) and BvP (8 feature columns) grants and their dedicated
  `MLB_MONEYLINE_AUDIT_DATABASE_URL` process routes remain unchanged. Focused
  offline tests cover the exact grant/rollback column sets, policy count,
  selector projection, and existing route contracts. These checks do not prove
  application behavior on a natural daily run. No production grants, policies,
  role attributes, aliases, credentials, or scheduler settings were changed.
- Process routing is prepared in the local commit
  `route MLB research readers through opt-in URL` with the dedicated
  `backend/shared/db/mlb_research.py` opt-in engine/connection helper.
  The helper chooses `MLB_RESEARCH_DATABASE_URL` only when one of the listed
  consumers explicitly calls it; without that variable it uses the caller's
  current URL. Opted-in SQLAlchemy transactions start with
  `SET TRANSACTION READ ONLY`, then assert
  `session_user=current_user=proppadia_mlb_research_login` and inherited
  membership in `proppadia_mlb_research_ro`. The direct psycopg and shared
  `pg_fetchall` variants begin `READ ONLY` transactions and enforce the same
  identity check. Generic `pg_connect`, `pg_fetchall`, `DATABASE_URL`, and
  `SUPABASE_DB_URL` resolution are unchanged.
- The exact routed consumers are `report_mlb_hits_environment.py` (shared
  psycopg reader helper), `run_mlb_hits_lane_selector_daily.py`,
  `run_mlb_hits_lane_selector_report.py`,
  `build_mlb_overlap_role_profile_watch.py`,
  `report_mlb_hits_recency_vs_baseline.py`,
  `report_mlb_hits_interaction_failure.py`,
  `audit_mlb_hits_feature_parity.py` (read-only SQLAlchemy engine helper), and
  `assemble_mlb_hits05_2026_season_to_date_evidence_v1.py` (direct psycopg
  read-only connection). No writer, repair, reconciliation-write, maintenance,
  Moneyline audit, or BvP verifier uses this helper. Existing
  `MLB_MONEYLINE_AUDIT_DATABASE_URL` routes remain intact.
- Focused offline coverage is in
  `backend/tests/test_mlb_research_readonly_routing.py`: URL selection and
  legacy fallback, pre-query read-only transaction setup, expected login and
  inherited role checks, failure on an unexpected identity, mapping-row shape
  for the shared fetch helper, and routing non-leakage into generic reads. It
  also checks all eight named consumer sources reference their intended reader
  helper and contain no direct DML. The run passed (`6 passed, 8 subtests
  passed`). These offline checks predate the production deployment. The bounded
  production consumer projections, representative rows, expected result types,
  and denied writes are recorded in the receipt below. Natural scheduled
  application outputs remain pending until process routing is activated.
- Approved daily reader routing was activated 2026-10-18 through three
  Makefile recipe-level assignments: `mlb-hits-environment-report`,
  `mlb-daily-upload-prep` (the `run_mlb_hits_lane_selector_report` and nested
  selector reader invocation), and `mlb-refresh-overlap-role-profile-watch`.
  Each assignment scopes `MLB_RESEARCH_DATABASE_URL` to its reader Python
  process and falls back only to the existing
  `MLB_MONEYLINE_AUDIT_DATABASE_URL` from ignored `backend/.env`; that
  established route uses `proppadia_mlb_research_login`. The research alias
  itself is not present in `backend/.env`. Generic database aliases, writer
  commands, the Moneyline/BvP routes, wrapper scheduling, and retry behavior
  remain unchanged. The tracked and installed wrapper hashes still match, so
  neither wrapper copy changed.
- `report_mlb_hits_recency_vs_baseline.py`,
  `report_mlb_hits_interaction_failure.py`,
  `audit_mlb_hits_feature_parity.py`, and
  `assemble_mlb_hits05_2026_season_to_date_evidence_v1.py` remain separately
  invoked; none was added to the daily schedule. The one-day feature-parity
  entrypoint completed using the research route. The two date-bounded recency
  reports connected and read through that route but failed downstream with a
  missing `d7_hits` dataframe column. The overlap watch could not form its
  local one-day selection join, and the selector entrypoint was blocked by the
  existing no-qualified-model gate before a database read. The season-to-date
  assembler was not run because it has a fixed five-month read and writes a
  full evidence package without a bounded output mode. These independent
  reader issues are recorded in the activation receipt and do not affect the
  three daily reader routes.
- Next natural-run checks remain open: confirm the three reader receipts and
  outputs under the effective research login; confirm unchanged writer routes
  and receipts, Moneyline/BvP reads, and ordinary schedule behavior; retain the
  first natural restricted source/training INSERT or protected NULL-fill
  evidence; decide and validate a separately approved route for the daily
  materialized-view refresh. If a reader fails, remove only its process-level
  research URL. Database rollback still requires separate database-change
  authorization.
- Exceptional maintenance remains a separate owner route: migration/rollback
  and phase activation tools, historical correction/backfill/recompute targets,
  and manual training regeneration. They are not daily scheduled consumers and
  must remain explicitly gated to their individually authorized maintenance
  operations; do not route them through ordinary ingest.
- References: `docs/contracts/database_write_isolation_plan.md`,
  `docs/contracts/mlb_restricted_writer_access_contract_v1.md`,
  `docs/operations/mlb_stat_derived_restricted_writer_readiness_2026-10-17.md`,
  `docs/operations/mlb_bvp_research_read_production_deployment_2026-10-17.md`,
  `backend/shared/db/pg.py`, the active daily wrapper, and the two MLB DH
  launch-agent definitions.
- Completion criteria: (1) verify the three process-scoped daily writer routes
  and each effective identity on the next natural run; (2) route only listed
  reader processes through the existing research login after separately
  approved activation; (3) production source-read grants, policies, query
  projections, row return, unrelated-column denial, and direct-write denial are
  now verified in the receipt below; (4) decide and validate a separately
  approved route for the daily materialized-view refresh; (5) retain the first
  natural restricted source/training INSERT or protected NULL-fill evidence;
  (6) verify opted-in reader outputs and unchanged writer receipts on the first
  natural run after activation.
  No alias, role, grant, credential, or scheduler change is authorized by this
  inventory.

- Integrated natural-run evidence, `local_daily_20261017T233005Z`
  (2026-10-17 16:30 PT; wrapper receipt `SUCCEEDED`, rc 0): roster refresh
  completed for 30/30 teams with 1,121 rows/upserts, but this run's retained
  output has no session identity assertion; restricted roster identity remains
  unverified. The BvP hook returned `BVP_INLINE_SUCCESS_ALREADY_EXISTS` for the
  previously certified same-date run (`local_daily_20261017T200003Z`), so it
  legitimately performed no second write/readback. That earlier receipt records
  286 durable rows verified by readback; it does not establish this run's
  restricted writer identity. Stat-derived ran with the restricted-ingest
  opt-in and completed its count reconciliation: two `game_info` rows were
  written; `player_stats`, legacy `player_derived_stats`, rolling sync, and
  synthetic training/outcome rows had zero writes because admitted candidates
  were unchanged or quarantined. No natural protected NULL fill or new source
  row was observed. The stat-derived receipts omit `session_user` and
  `current_user`, so this run does not directly evidence the effective writer
  identity. The run-specific receipts are under
  `artifacts/ops/mlb_stat_derived_natural_run_evidence_v1/stat-derived-20261017T233546Z-6e45c2f654/`.
  Rolling integrity passed 2026-10-08 through 2026-10-17 at 100% d7/d15/d30
  coverage. Completed-slate reconciliation remains source-not-ready: the
  finalized-data check found zero `model_training_props` and `player_stats`
  rows for 2026-10-16, and the bounded recovery refused game `849817` because
  its official player-stat payload was missing. The wrapper receipt and logs
  are in `artifacts/ops/mlb_wrapper_run_receipts/2026-10-17/` and
  `artifacts/ops/mlb_refresh_daily.{out,err}.log`; see also
  `artifacts/ops/mlb_rolling_integrity_receipts/2026-10-17/local_daily_20261017T233005Z.json`.
  These results do not close the remaining natural effective-identity,
  first-insert/NULL-fill, reconciliation, or view-refresh checks.

- Offline follow-up, 2026-10-18: the roster caller's `unique_player_team`
  fallback now retries by official `player_id`/`team_id` only, preserving the
  existing display name and team; unrelated unique violations still fail. The
  daily actual-wager reconcile now records `skipped_no_qualified_model` when
  the configured authority is exactly `NO_QUALIFIED_MLB_MODEL`; otherwise its
  existing required-upload checks and failure status remain active. Focused
  offline regressions cover both decisions. No migration, role, grant, or data
  change was made. The natural roster path and reconciler remain operationally
  unverified after these local corrections.

- Natural validation correction, `local_daily_20261018T200005Z` (2026-10-18
  13:00 PT): the run attempted actual-wager reconciliation at 20:10Z and failed
  because the expected CSV was absent, despite upload stages later recording
  `skipped_no_qualified_model`. LaunchAgent's ProgramArguments point to
  `/Users/jerrystrain/bin/proppadia_mlb_refresh_daily.sh` (installed
  2026-10-17 17:38 PT, SHA-256
  `314fcd4e7abae738d19a735c94f3e49a5ee281cf703940ec7402dda33efefeb5`), which
  lacked the skip branch committed in `e254c9a5` and called the reconciler
  unconditionally. In wrapper order, the book-upload guard runs before actual
  reconciliation and exposes its skip status; daily ranking/Quick Card upload
  prep and their statuses run afterward. The correction consumes the earlier
  book-upload guard status and confirms `NO_QUALIFIED_MLB_MODEL` before
  recording the actual-wager reconcile as skipped. The qualified-model path
  still invokes the reconciler, preserving missing-input failure behavior. A
  focused offline regression covers absent CSV plus skipped book, ranking, and
  Quick Card uploads and asserts no reconciler call. The observed natural run
  is retained unchanged. The LaunchAgent target was replaced with the validated
  committed wrapper (SHA-256
  `48d1760049d1a4dc7d717b2bcec4a37cba0b929a4fa50cc838814b31e927a79a`); it was
  not invoked during this follow-up.

- Production source-read permission subtask: **COMPLETE — deployed and verified
  2026-10-17**. After confirming the production project ref
  `cnwwhhmpashijqbspvhf`, database `postgres`, PostgreSQL 15.8, owner session,
  and an idle MLB wrapper, the exact reviewed migration at
  `backend/mlb/sql/migrations/20261017_mlb_research_source_read.sql` was
  applied and committed. Its SHA-256 is
  `c19de80ffa71ddb324299dbb750ccd8064833625bb246fcf902b84d8ee8af024`.
  Catalog verification found all 92 inventoried column grants on the six
  relations, all four expected research SELECT policies, and both research
  roles still `NOBYPASSRLS`. Through
  `proppadia_mlb_research_login`, all eight routed consumer groups returned
  representative rows across 17 bounded SELECT probes, including the exact
  61-column selector projection. The unrelated `player_stats.total_bases`
  SELECT and inert direct INSERT/UPDATE/DELETE probes were denied with SQLSTATE
  `42501`. Existing Moneyline prediction/outcome (16/9 columns) and BvP feature
  (8 columns) reads returned rows through their existing dedicated route.
  Receipt: `artifacts/operational/mlb/research_source_read_deployment/2026-10-17/verification_receipt.json`.
  The research URL was passed only to the one-off verifier process; scheduled
  reader routing was activated separately on 2026-10-18 as recorded in the
  reader activation receipt. No source, training, prediction, or outcome
  rows were changed. Focused offline routing/migration tests passed: 9 tests
  and 8 subtests.
- Daily reader routing activation: **COMPLETE — process-scoped on 2026-10-18**.
  Focused offline tests passed (10 tests, 13 subtests). The hits environment
  report completed alone for 2026-07-24 and produced bounded output in
  `/private/tmp`; the feature-parity reader completed for a one-day window and
  returned 323 training rows. See
  `artifacts/operational/mlb/research_reader_activation/2026-10-17/activation_receipt.json`
  for per-reader outcomes and remaining natural-run checks.
- Follow-up for the two separately invoked hits reports: the SQL projections
  already supplied `d7_hits`/`d30_hits`; the report merge collided with those
  names in the reconciliation CSV and pandas renamed both copies with `_x`/
  `_y`, while downstream calculations expected the database feature names.
  Both reports now use the database-backed snapshot as the canonical unsuffixed
  columns and suffix only colliding reconciliation columns. The focused
  regression test passed for both entrypoints (`2 passed`). Bounded one-day
  production reads for 2026-04-09 completed through the existing research
  connection: recency returned 114 side rows; interaction returned 114 side
  rows and 153 surface rows. The shared research helper enforced a read-only
  transaction and checked `session_user=current_user=proppadia_mlb_research_login`
  with `proppadia_mlb_research_ro` inherited. Outputs were written under
  `/private/tmp`. This closes the report dataframe failure; it does not change
  either report's feature definitions or calculations.
- The `local_daily_20261017T233005Z` workspace build did not reach the view
  refresh. The stdout log starts the build at 23:38:48Z and points to
  `backend/mlb/exports/odds_history/2026-10-17/mlb_slate_output.csv`; stderr at
  23:38:49Z records `FileNotFoundError: slate csv not found` and
  `workspace build failed rc=1`. There is no run-specific
  `START mlb-today workspace materialized view refresh` or
  `refresh_today_workspace_views()` evidence after that failure. Thus the four
  materialized views and `/mlb/today` remain unverified for this run. No refresh
  was retried as part of this read-only verification.
- Follow-up trace confirms the missing slate was downstream of the existing
  qualification gate, not a date or filename mismatch: the run's retained
  StatsAPI schedule has one game on 2026-10-17 (`849816`, description `ALCS
  Game 4`, source `gameType=L`). Its retained odds snapshot has one event, 9
  bookmakers, and 978 outcomes across 16 market types. The wrapper explicitly
  logged `SKIP MLB slate output: NO_QUALIFIED_MLB_MODEL` at 23:38:37Z because
  the model authority blocks production predictions. Therefore this was a real
  postseason slate with market data but no qualified prediction slate; it was
  not a no-game date. The workspace build began at 23:38:48Z and requires the
  archived model slate and wide prediction files. The postseason phase remains
  classified from the source as `gameType=L`.
- The guarded slate-output command's existing status-file contract is now
  carried into the workspace build. The daily wrapper supplies a run-scoped
  status path; the guard writes `SKIPPED operation=production_slate_generation`
  only when it catches the explicit `NO_QUALIFIED_MLB_MODEL` gate, and writes
  `SUCCESS operation=production_slate_generation` on qualified completion.
  The workspace builder skips file lookup only for the exact skip status,
  reports `status=EXPECTED_SKIP`, and returns a distinct exit code. The wrapper then skips both workspace
  staging and view refresh, preserving previously populated views. A success
  status follows the existing path; missing slate or wide files still fail
  through the existing warning path and do not refresh views. No model gate,
  prediction, or slate-generation behavior changed, and no placeholder files
  or market rows are created. Offline regression coverage exercises qualified
  build success, explicit gate skip, and unexpected missing input, plus the
  guard's `SUCCESS`/`SKIPPED` status contract. Retained file parsing still
  confirms 134 slate rows and 128 wide rows after identity deduplication.
- The qualification-aware wrapper was installed at the existing LaunchAgent
  path on 2026-10-18 after confirming the job was idle and no matching MLB
  wrapper or child process was active. The installed executable is byte-identical
  to the tracked source at commit `59ad1360`, mode `0755`; the prior executable
  is retained at
  `/Users/jerrystrain/bin/proppadia_mlb_refresh_daily.sh.pre_qualification_skip_20261018T003831Z`.
  Installation evidence, including hashes, LaunchAgent state, and focused test
  results, is recorded in
  `docs/operations/mlb_qualification_aware_workspace_wrapper_installation_receipt_2026-10-18.json`.
  The next natural run must show `EXPECTED_SKIP` and no staging or view refresh
  when qualification is explicitly skipped. After a qualified model produces
  date-matched files, verify nonzero staging, `SET ROLE
  proppadia_mlb_ingest`, the refresh function's four-view order, and
  `/mlb/today` readback.
- Restricted writer receipts now capture separate `session_user` and
  `current_user`, the `SET ROLE proppadia_mlb_ingest` transition, and an
  explicit restricted-identity verification flag. Stat-derived date receipts
  include this evidence; the roster writer emits a versioned JSON execution
  receipt in its retained stdout. Unrestricted connections report their actual
  identity with restricted flags false and no restricted role label. Offline
  tests cover both connection modes. The October 17 receipts remain historical
  and unchanged; the new evidence will first appear on the next natural run.
- Reconciliation remains legitimately blocked by official source readiness:
  the Oct 16 finalized-data check found zero `model_training_props` and
  `player_stats` rows, and the bounded recovery refused game `849817` because
  its official player-stat payload was missing. No source or reconciliation
  writes were made.

### Postseason exact-game authority and delayed-start status — diagnosis 2026-10-18

- Active authority: `active_selection.json` selects V4 descriptor SHA-256
  `7828f1bdd35fa9fa763d8e7100a4215d4fa5fb928d13497535f27872bdd47a77`;
  the active selection bytes hash to
  `1a3a1ea4e5935c247ef0ac96e06595727233c7086d704543b73cd548693a1d57`.
  V4 has 2,934 exact games, 15 postseason identities, and date coverage through
  2026-10-05. Its proposal hash is
  `bd6753e5fe4c9d3eca4f3b083d20ea56c791686ff9988e430c69c348a040796d`.
  The prepared V4 child added only Division Series games
  `849823, 849825, 849828, 849829, 849830, 849835` from its two pinned
  schedule sources; V4 is now promoted and active. It does not cover the
  current ALCS games. At diagnosis time no later prepared ALCS candidate
  descriptor was present in the authority snapshot tree; the follow-up proposal
  below now prepares one without changing active selection.
- Hash-verified retained current-slate schedule census for Oct 16–18 finds
  exactly two postseason gamePks absent from V4: `849817` and `849816`. Both
  are 2026 `gameType=L`, phase `POSTSEASON`, round
  `LEAGUE_CHAMPIONSHIP_SERIES`, source label `AL Championship Series`.
  `849817` was listed for official date Oct 16 at
  `2026-10-17T00:00:00Z`; its Oct 16 23:30Z current-slate observation was
  status `(Preview, P, PI, Delayed Start)`, reason `Inclement Weather`, with
  no relationship fields. Its Oct 18 row is scheduled for
  `2026-10-18T21:08:00Z`, official date Oct 18, with
  `rescheduledFrom=2026-10-17T00:00:00Z`, no rescheduled gamePk/date or resume
  fields, and status `(Preview, S, S, Scheduled)` before the later
  `(Preview, P, P, Pre-Game)` observation. The Oct 17 history response records
  the original `849817` as `(Final, D, DR, Postponed)` / Rain, then the Oct 18
  schedule response retains the same gamePk and explicit `rescheduledFrom`;
  its selection receipt labels it `ALCS Game 5, Makeup of 10/16`. This is
  sufficient retained evidence for one rescheduled exact-game identity, not a
  second game. The old appearance's changed `officialDate` and the source
  description changing from Game 4 to Game 5 are explained by the explicit
  same-PK reschedule relationship; no team, season, gameType, or series-label
  conflict was found.
- `849816` is the separate ALCS Game 4: official date Oct 17, scheduled
  `2026-10-18T00:08:00Z`, with no reschedule/resume relationship fields. Its
  Oct 18 history receipts report `(Final, F, F, Final)`. It is not the makeup
  game and must remain a separate exact authority record.
- Schedule evidence hashes (paths are under
  `artifacts/ops/mlb_current_slate_sources/`): Oct 16 scheduled `849817`
  `c113b20b6cee9743148b878214eaa22335e284c38f84f61077bf213ef474399d`;
  Oct 16 18:00Z/20:00Z scheduled source
  `0dcec094c71f116e0bd32c5f0dc20c709746bc303f8526ea989bdf91c8b59b8b`;
  Oct 16 delayed-start observation
  `50e2a6d70ec32797a9cfacbda05fd549a290d49c6d753e905751cdfb7800554c`;
  Oct 17 12:00Z/15:00Z 849816 schedule
  `ab5a19155ddc389d2a59d2bca60e39e9daa1b5fb1274e51d55aefb740550b248`;
  Oct 17 18:00Z/20:00Z 849816 schedule
  `770ba78173153be0a873419fc8c9ea1b491df429b04f429132f84ac5615a45cc`;
  Oct 17 23:30Z 849816 pre-game schedule
  `eb9df5f1fb5c99802a512c6283939e04902112fa0a5f3d5a3a4f663955bdcc8d`;
  Oct 18 rescheduled `849817` current schedule
  `22f0d8d72f4b126487b64a65f363a68a605795815f7be1e6dd53fa7634597133`;
  Oct 18 15:00Z rescheduled `849817` current schedule
  `25e643297292ff12cb4f082be7dc9099d828d464eedb5f4052e383c67a6fd558`;
  Oct 18 later pre-game schedule
  `3a3c1a8946b98e9d8ef04f230507331386a9080c7382f2fea9bf11b700aa07c4`.
  Corresponding history schedule hashes: Oct 16 pre-delay
  `9046263ecb0f6ac45fb5a8eba4964f87a0c9da2c8c5b36480d67a22c3262c3ec`,
  Oct 16 18:00Z scheduled
  `323df0c70179d1dd6252bd7a9bb97923746a91ba796df4454d70ae2f1a642095`,
  delayed `9727b5fd087e484491736ba7402331ab8318a137a27e5bdac12fc7f340bbc295`,
  Oct 17 postponed/849816 history slate
  `e4d2702e081d5daefeac97d6c69e3d6f74ae1980e55ace938ebacd0577aa1f72`,
  Oct 17 18:00Z/20:00Z postponed/849816 history slate
  `0ca8446b11800c8f94cc63c629c05840331e4f744820586f522ec63b653f6157`,
  Oct 17 later pre-game history slate
  `39713994efc29bd4e271e8e8a33e0f172911393c0984a4334275cde3ed0dba5b`,
  Oct 18 early slate `7bef90a46dffd94a967b4fb75dc2ba00a1a26d5dd46534a642526dca4b843f3d`,
  Oct 18 15:00Z history slate
  `977818d600e9f423151632997e942d9650873d723f2690943a9f4b71804fd448`,
  later pre-game slate `d5adc80cf2e97a7ba67e8d67a4081ba14061d1aac7e28155a0fdb238219a14b4`.
- Selection receipts: Oct 16 12:00Z scheduled selection
  `411e5c85b2625e431c6ff3aa772a8a92b0a27a1b562b5d5487a6892bc170bfaf`,
  Oct 16 15:00Z scheduled selection
  `d2241b56915c3f83f9def7a39183c91570169229ae00f4b3759e24998b099b07`,
  Oct 16 18:00Z scheduled selection
  `bd4bee0ed38c1f21ff221fe2649ad723b1325197c55e6940fccd5c047c03de19`,
  final Oct 16 scheduled selection
  `b3c36b98eaad1f641d323d764d047c59c7015945eda97d383abc6fe8cb3ae56e`;
  Oct 18 selection receipts
  `6c9c1b4c987e37bbacff708bd210a3157c082ce82f822f39aa85c87aac725f70`,
  `690baf124ccb723eefa5d7c3d474f119f4d78b39701186f7cf01dc800875070f`,
  and `b3c891f1c72309e6d6adb8b809ea56f6f1cad0aff50a25690e3a717982a208e6`.
  The Oct 18 selection files show 849817's old postponed and replacement
  appearances together and separately select final 849816. Run-bound Moneyline
  attempt receipt hashes, in run order, are Oct 16 12:00Z
  `15d1f73bf21fea685d6a1b648ae37aa9c9c2d83ed07359bede4064c27147ec2f`,
  15:00Z `1f2d065c6193a5f61bda09d1ca9f0eb5b7200a7cbc7fd362b8132c021b1b98bb`,
  18:00Z `d4795bbaf51abdc92c622174416da2f2373df5ae00bcf8aa34933b9834a4f911`,
  20:00Z `700c26d618b55e51db607ab19a8e5ae507bef66bf7276b5f3bf0a999dae4439b`,
  and Oct 18 12:00Z `764928ed13bdde3479b74dfaeb5c4d3fac1460849546d2ef629ee5d0942fd45b`,
  15:00Z `db34ca54b0591f01cc27158be70999a8909285357359199fa5fd54e5f0c8b696`,
  18:00Z `372558ed2a30d405b6a62d09f4834eab23328be15674ca269c2d2a722189c08a`.
  These are all retained attempt receipts in those date folders; no Oct 17
  attempt receipt or selection receipt is present. Generated attempt receipts
  are `COMPLETED` under V4, bind their current schedule source hash and the
  active descriptor, and include source-bound exact game decisions. All
  inspected source and receipt hashes were recomputed from retained bytes; no
  provider or database access was used.
- The runtime overlay in
  `backend/mlb/season_transition/runtime_schedule_authority_v1.py` rejects
  `(Preview, P, PI, Delayed Start)`: `_validate_new_postseason_game` allows
  Preview/S/S, Preview/P/P, selected Live tuples, and Final/F/F or Final/O/O.
  This is distinct from missing exact-game authority and from terminal
  postponement evidence. Keep `Postponed` / `(Final, D, DR)` rejected by this
  runtime overlay; the Moneyline history finality selector already classifies
  it as non-playable and does not fetch a final feed for that appearance.
- Smallest source-bound authority proposal: prepare a new immutable versioned
  child of active V4 with exactly `849817` and `849816`, derived from and pinned
  to retained current-slate schedules `c113b20b6cee9743148b878214eaa22335e284c38f84f61077bf213ef474399d`,
  `50e2a6d70ec32797a9cfacbda05fd549a290d49c6d753e905751cdfb7800554c`,
  `ab5a19155ddc389d2a59d2bca60e39e9daa1b5fb1274e51d55aefb740550b248`,
  `22f0d8d72f4b126487b64a65f363a68a605795815f7be1e6dd53fa7634597133`, and
  `3a3c1a8946b98e9d8ef04f230507331386a9080c7382f2fea9bf11b700aa07c4`, with
  retained history corroboration hashes listed above. Preserve V4 rows
  byte-for-byte, bind all schedule source hashes and relationship fields, and
  describe exact-date coverage as Oct 16–18 only where supported by the
  selected sources. Do not extend the
  agreement V4 acquisition horizon or infer any other game. A descriptor
  activation is a separate reviewed action.
- Separate narrow status-policy proposal: admit exactly
  `(abstractGameState=Preview, abstractGameCode=P, codedGameState=P,
  statusCode=PI, detailedState=Delayed Start)` for a complete, hash-verified
  new postseason schedule identity; retain existing tuples and fail closed for
  unknown, inconsistent, conflicting, and terminal statuses. This only addresses the
  observed Oct 16 delayed-start shape. The code paths are
  `backend/mlb/scripts/run_mlb_public_game_moneyline_daily_v1.py`,
  `backend/mlb/scripts/build_mlb_predictions_wide.py`,
  `backend/mlb/scripts/run_mlb_exact_game_feature_shadow_v1.py`,
  `backend/mlb/scripts/audit_mlb_moneyline_probability_region_premise_v1.py`,
  `backend/mlb/scripts/run_mlb_totals_c_shadow_daily_v1.py`,
  `backend/mlb/scripts/run_mlb_totals_prospective_shadow_daily_v1.py`,
  `backend/mlb/scripts/run_mlb_totals_prospective_shadow_v1.py`,
  `backend/mlb/scripts/score_mlb_hits05_full_board_shadow_v1.py`,
  `backend/mlb/totals_predictions/phase_gating_v1.py`, and
  `backend/mlb/hits05_full_board_shadow/phase_gating_v1.py`. The source
  extension affects active-descriptor loading in these same consumers. The
  offline test paths to update are
  `backend/mlb/tests/test_mlb_postseason_runtime_schedule_authority_v1.py`,
  `backend/mlb/tests/test_mlb_wide_runtime_schedule_phase_authority_v1.py`,
  `backend/mlb/tests/test_mlb_2026_moneyline_phase_gating_v1.py`,
  `backend/mlb/tests/test_mlb_2026_totals_phase_gating_v1.py`, and
  `backend/mlb/tests/test_mlb_2026_full_board_hits_phase_gating_v1.py`.
  Cover the exact delayed tuple, unknown and conflicting tuples, terminal
  postponement rejection, both exact ALCS game identities, unknown gamePk
  rejection, and byte-identical preservation of the V4 predecessor rows.
- Proposal prepared 2026-10-18: `docs/contracts/mlb_2026_postseason_alcs_authority_v5/`
  and `backend/mlb/season_transition/authority_snapshots/v5/`. The governed
  inactive child appends exactly 849816 and 849817 to the unchanged V4
  proposal prefix: 2,936 rows total, 17 postseason records, scheduled-date
  coverage through Oct 18. Descriptor SHA-256
  `fa639c543ba77bab4ca4a5a853ec78cb10eaf2163b7cebddad6156eeed4d941d`,
  proposal SHA-256
  `2eac7837294784c925d14d054cb5278f400baa1a5431fba310a14021cdce1ec5`,
  source-manifest SHA-256
  `7aa66ac4e6a5fe71a1869ec88cbae1136063150750ff7d5332935a73c9af6e09`,
  and source-set SHA-256
  `99761a634131cd885da524ab83b9eca9404058bbdee3dc17307955aa4caae812`.
  Selected source schedules are pinned at SHA-256 `ab5a19155ddc389d2a59d2bca60e39e9daa1b5fb1274e51d55aefb740550b248`
  (849816), `22f0d8d72f4b126487b64a65f363a68a605795815f7be1e6dd53fa7634597133`
  (849817, including `rescheduledFrom`), and
  `7bef90a46dffd94a967b4fb75dc2ba00a1a26d5dd46534a642526dca4b843f3d`
  (849816 corroboration). The source set also pins the Oct 16 delayed-start
  schedule, Oct 18 repeated schedule observations, Oct 18 postponement history,
  and all three Oct 18 selection receipts listed above.
- The proposed active-selection JSON SHA-256 is
  `1690f8be895918ca0dab962ed252f6df8b7e93cfccb84c870f8209be16d6e04a`.
  At proposal preparation, the active-selection file was byte-identical at
  `1a3a1ea4e5935c247ef0ac96e06595727233c7086d704543b73cd548693a1d57` and
  selecting V4. The pre-activation package validator returned
  `GOVERNED_CHILD_VALID_INACTIVE`; 16 focused tests passed.
- Status: **ACTIVE — reviewed V5 source-bound ALCS authority selected and the
  exact delayed-start tuple wired into the runtime overlay (2026-10-18)**.
  Compare-and-swap replaced only the V4 selector bytes pinned above with
  proposed selection SHA-256
  `1690f8be895918ca0dab962ed252f6df8b7e93cfccb84c870f8209be16d6e04a`.
  The extension adds only exact gamePks `849816` and `849817`; descriptor SHA-256
  `fa639c543ba77bab4ca4a5a853ec78cb10eaf2163b7cebddad6156eeed4d941d`,
  proposal SHA-256
  `2eac7837294784c925d14d054cb5278f400baa1a5431fba310a14021cdce1ec5`,
  source-manifest SHA-256
  `7aa66ac4e6a5fe71a1869ec88cbae1136063150750ff7d5332935a73c9af6e09`, and
  source-set SHA-256
  `99761a634131cd885da524ab83b9eca9404058bbdee3dc17307955aa4caae812`.
  The 849817 `rescheduledFrom=2026-10-17T00:00:00Z` link is preserved. Runtime
  policy admits exactly `Preview / P / P / PI / Delayed Start` after existing
  exact-identity and source-hash checks; unknown/conflicting states and
  terminal `Final / D / DR` remain fail-closed. The retained positive schedule
  hash is `50e2a6d70ec32797a9cfacbda05fd549a290d49c6d753e905751cdfb7800554c`.
  Package validation and focused runtime/authority tests passed after
  activation. Regular-season close remained unchanged at SHA-256
  `fa96e14158d6c5e77856be9d03a8d4eae1b2c4eb922442fb20f13a1ec1e112e3`.

### P2.3 Review broad API-role permissions against consumer dependencies

- Status: **PENDING — initial MLB dependencies and narrow research-read gap
  recorded; API-role consumer review is incomplete**. The current owner alias
  bypasses ordinary grant boundaries. Restricted ingest has the fixed writer
  EXECUTE rights and column-scoped derived-stat writes described in P2.2.
  The research login's inspected core-relation scope currently includes eight
  `prop_features_precomputed` columns and the documented moneyline audit
  column grants; this remains insufficient for the additional MLB research
  reads inventoried in P2.2. These checks do not establish which hosted/API consumers
  depend on broad `anon`, `authenticated`, or `service_role` grants.
- No API-role permission or policy was changed. Continue to map actual hosted
  and local consumers before considering revocations.
- Reference: `docs/contracts/database_write_isolation_plan.md`.
- Completion: map actual hosted and local consumers to the broad API-role
  grants they require, record verified dependencies and an incremental
  revocation plan, and obtain the separately authorized change before changing
  any grant.

### P2.4 Retire remaining hosted GitHub cron workflows

- Status: **COMPLETE LOCALLY — remote publication pending review**. The owner
  retired GitHub-hosted cron automation. The four remaining local workflow
  files were manual-only (`workflow_dispatch`) and called missing or archived
  legacy scripts, so they were removed. The earlier scheduled roster workflow
  was removed locally in commit `a1ae4b6a`.
- The October 17, 2026 read-only remote inventory contained five disabled
  workflows: those four manual wrappers and the roster workflow with
  `schedule` plus `workflow_dispatch`. No workflow runs or remote changes were
  made. The remote files remain pending reviewed publication.
- The legacy GitHub `SUPABASE_DB_URL` reference was confined to the retired
  roster workflow in the inspected remote inventory; the four manual wrappers
  use other secret names. Secret values were not inspected and no secrets were
  changed.
- Local Mac commands, launchd jobs, and database routing remain unchanged.
- Publish only the roster retirement and this follow-up retirement in an
  isolated worktree based on `origin/main`; do not push the ahead local
  `main` branch.

### P2.5 Off-season MLB roster-only refresh (2026-11-03)

- Status: **CLOSED 2026-11-04 — installed and verified.**
  - The operator installed the job on 2026-11-03.
  - A manual kickstart that evening logged
    `PASS mlb full roster refresh date=2026-11-03 teams_ok=30/30 roster_rows=1099
    upserts=1099` under `proppadia_mlb_ingest`.
  - The live `/api/mlb/roster-freshness` check then returned
    `status: pass` (`age_hours` 0.04).
  - The first scheduled 06:15 run on 2026-11-04 logged the same PASS line for
    2026-11-04 (`artifacts/ops/mlb_offseason_roster_refresh.out.log`).
  - At the 2027 restart, run the install script with `--rollback`.
- Prior status: **IMPLEMENTED LOCALLY — operator install pending**. Pausing the MLB
  LaunchAgents on 2026-10-29 also stopped the roster refresh, so the ops
  page's MLB Roster Freshness check failed (`mlb.player_ids` last updated
  2026-10-29 15:43 UTC). The operator chose a separate daily roster-only job
  over a non-failing check or leaving it failing. The 30-hour check is
  unchanged.
- Job: `com.proppadia.mlb.offseason-roster-refresh` at 06:15 local runs
  `bin/mlb_offseason_roster_refresh.sh`, which runs only
  `make mlb-roster-refresh-all` under restricted ingest with the daily
  wrapper's retries. It skips itself while `com.proppadia.mlb.refresh.daily`
  is loaded. Template: `backend/mlb/launchagents/`; tests:
  `backend/mlb/tests/test_mlb_offseason_roster_refresh_launchagent.py`.
- Off-season roster check (2026-11-03, read-only): the StatsAPI `active`
  roster has returned the 40-man roster since the regular season ended (40 on
  2026-10-28), so the paused job already ran on that shape through October.
  Smaller November counts are free-agent departures; marking those players
  inactive is intended.
- Open: the operator runs `bin/mlb_install_offseason_roster_refresh.sh`, then
  confirms the first run's `PASS mlb full roster refresh` line in
  `artifacts/ops/mlb_offseason_roster_refresh.out.log` and the ops check
  returning to PASS. At the 2027 restart, run the script with `--rollback`.

### P2.6 Postseason grading inventory before the closeout package (2026-11-04)

- Status: **CLOSED 2026-11-04.**
  - The Hits backfill and the Moneyline grader fix are both done (below).
  - The postseason closeout package is written
    (`artifacts/operational/mlb/season_close/2026/postseason_closeout.json`,
    `POSTSEASON_CLOSEOUT_READY`), with the remaining known exceptions listed in
    it. See the closeout plan README.
  - Items 4 and 5 were resolved later on 2026-11-04 (below), after the
    package was written. The write-once package still lists starter workload
    as an exception.
  - Prior status: OPEN — inventory done (read-only); fixes need operator
    decisions.
  The postseason population is complete (V7 phase authority, 40 games, all
  Final). Rows were matched to it by exact gamePk. Database reads used the
  research login. No writes and no network requests were made. Scratch:
  `tmp/postseason_grading/`.
- **Fully graded:**
  - **Moneyline** (`mlb.public_game_moneyline_predictions` / `_outcomes`): 33
    games, 34 rows, all graded.
  - **RAW Totals** (`totals_shadow_v1.sqlite3`): 2 games (10-04), both graded.
    After that, `--evaluation-phase REGULAR_SEASON` skipped the postseason
    (`TOTALS_SHADOW_DAILY_NO_GAMES_IN_PHASE`).
  - **DH forward** (`forward_{prediction,outcome}_ledger_v1.csv`): all 40 games
    graded.
- **Never predicted postseason, by design:** Totals C (last game 09-27) and
  market strong agreement v4 (`SKIPPED_OUTSIDE_FROZEN_REGULAR_SEASON_HORIZON`,
  no charged request).
- **Gaps:**
  1. **Full-board Hits** (`hits05_full_board_shadow_v1.sqlite3`): 21 games
     predicted (333 rows), only 2 graded (849816, 849817 on 10-18). Ungraded:
     - D: 849822, 849823, 849825, 849827, 849831, 849832, 849838
     - L: 849809, 849810, 849812, 849813, 849815, 849818, 849820
     - W: 849799, 849802, 849803, 849804, 849805

     The daily runner grades only the previous day and never retries a missed
     day. Logged results: `PENDING_CANONICAL_COMPLETENESS` (10-03, 10-05,
     10-06), `COMPLETENESS_NOT_EXACT` (10-22), and missed or failed next-day
     runs (10-09, 10-20, 10-21).
     **Backfilled 2026-11-04 (operator-approved): all 21 predicted games are
     now graded.**
     - It used the existing `grade_date` from
       `grade_mlb_hits05_full_board_shadow_v1.py` for 14 slates: 10-04, 07, 08,
       10, 11, 12, 13, 15, 19, 23, 24, 26, 27 and 28. Outcomes came from
       `mlb.model_training_props` through the research login
       (`MLB_RESEARCH_DATABASE_URL`, set from the audit URL as in the daily
       wrapper; fallback refused).
     - Result: 288 outcomes appended, 0 conflicts, 1 `NO_APPEARANCE_UNRESOLVED`
       (10-04). Outcome rows went from 6,075 to 6,363.
     - A rehearsal on a copy matched exactly, and a re-run is idempotent
       (0 added).
     - The 10-08 completeness CSV was missing. It was built with
       `player_stats_game_completeness --mode date --date 2026-10-08`: free
       StatsAPI reads and the research login, 849832 `COMPLETE_EXACT`.
     - The validator's data checks all pass. The only failure,
       `package_sha256_manifest`, is the pre-existing frozen code-hash pin on
       three changed scripts. It fails identically before the backfill.
     - Pre-backfill copy:
       `tmp/hits05_backfill/before_backfill_2026-11-04.sqlite3`; scripts in
       `tmp/hits05_backfill/`.
     - 849817's 10-16 rows (the postponed date) are deliberately left ungraded.
  2. **Moneyline 849817:** it was predicted on 10-16 (a postponed date) and
     again on 10-18. Both rows were graded against the 10-18 final. DH forward
     correctly left its two 10-16 rows ungraded.
     **Grader fixed 2026-11-04 (operator-approved):** a prediction is now graded
     only by the final on its own official date. Predictions for a postponed
     date stay void (`durable_store_v1.fetch_ungraded_final_predictions`, test
     `08h`).
     - The same defect also graded 824785's 09-22 prediction by its 09-23
       makeup. That game was graded once, so it isn't a duplicate.
     - Both existing outcome rows stay as they are. The table is append-only,
       and removing them would need owner-level access. They are known
       exceptions; see
       `docs/contracts/mlb_moneyline_postponed_rescheduled_finality_correction_v1/README.md`.
  3. **Moneyline, 7 games never predicted:** 849844, 849828, 849829, 849835,
     849825, 849830 and 849816. The hook failed on 10-02/10-03 (rc 1/3) and on a
     10-04 DNS error; the rest had already started (inferred). This is a
     coverage gap, not a grading gap.
  4. **Starter skill workload:** 27 postseason games observed, but outcomes
     have never been bound for any row all season (72 rows `pending`). This is
     lane-wide.
     **Resolved 2026-11-04.**
     - Cause: the daily job updates its own slate before the games, when the
       slate is never "completed", and nothing retried later.
     - Re-running `update_mlb_starter_skill_workload_observation` for all 72
       slates (research login only; rehearsed on a copy; pregame fields
       unchanged) bound 71 `bound_sufficient`.
     - 10-16 is correctly `pending_or_unavailable`: only the postponed 849817
       was on that date.
     - The lane's stage label is now `MODELING_READINESS_DECISION_DUE` (71
       eligible slates). That is a research review, not acted on.
     - Going forward,
       `run_mlb_starter_skill_workload_daily_research.py` calls the new
       `rebind_pending_completed_slates` after each update. It retries every
       earlier completed slate still pending (test
       `RebindPendingCompletedSlatesTests`).
     - Pre-change index copy: `tmp/starter_bind/obs_before_2026-11-04/`.
  5. **Regular season, RAW Totals:** 15 predictions from 09-27 are still
     `DEFERRED_OFFICIAL_FINAL_UNAVAILABLE`.
     **Resolved 2026-11-04.**
     - Cause: the 09-27 player-stats completeness folder (official live feeds)
       was never built.
     - It was built with `player_stats_game_completeness --mode date --date
       2026-09-27` (free StatsAPI and the research login; 15/15
       `COMPLETE_EXACT`).
     - `grade_mlb_totals_prospective_shadow_v1 --date 2026-09-27
       --allow-partial` then graded 14. The ledger now has 625 predictions and
       624 outcomes, with prediction rows unchanged.
     - The remaining row, 823490, is the authoritatively cancelled game
       (`NONPLAYABLE_TERMINAL`), so it stays void.
     - Ledger backup: `tmp/totals_0927/before_grade_2026-11-04.sqlite3`.
- **Paid requests:** 104 Pinnacle main-market captures (10-04 to 10-29), 104
  requests, 306 credits, all HTTP 200
  (`backend/mlb/exports/market_history/full_game_totals/<date>/<run>/pinnacle/`).
- **Observation-only lanes** (no graded predictions): exact-game feature
  shadow, BvP (no postseason gamePks), and market snapshots
  (`full_game_totals_v1.sqlite3`, 29 games). `mlb.model_training_props` holds
  outcomes for all 40 games.

## Daily Signal Cleanup Follow-ups (2026-10-18)

Commits `bdad28b6`, `1f5a71a3`, and `34960e87` removed retired-lane warnings,
made the totals lifecycle report an idle phase instead of failing, added a
bounded network wait after wake, and dropped the retired `rbis` model from the
readiness probe. Remaining items found while doing that work:

- **Private Totals idle status not yet observed naturally.** The next daily
  run should write `TOTALS_SHADOW_DAILY_NO_GAMES_IN_PHASE`; confirm the Ops
  Brief then reports `PASS` or only actionable issues.
- **Readiness probe still checks retired prop models.** All Prod12 prop models
  lack production authority (`NO_QUALIFIED_MLB_PROP_MODEL`); decide whether
  the daily prediction probe should run at all until a prop model qualifies.
- **Invariant WARN: weekly research snapshot due but missing.** Determine
  whether the snapshot producer is still scheduled, then fix or retire it.
- **Invariant WARN: backfill/status doc scope.** A producer rewrites
  `artifacts/analysis/mlb/research_gap_analysis/pa_backfill_validation.md`
  daily without a scope statement; add the statement at the producer.
- **Pre-existing failing tests (unchanged by this work):**
  `test_mlb_2026_ops_brief_and_daily_index_phase_gating_v1` (2 tests pinned to
  a 2934-game phase population; live is 2936) and
  `test_totals_daily_integration_v1::test_existing_identity_is_bypassed_before_context_reconstruction`
  (patches a removed `load_retained_schedule`).

## Public game predictions on Render (2026-10-19)

`GET /api/mlb/game-predictions` returned `503 GamePhaseAuthorityError:
GAME_PHASE_EVIDENCE_MISSING` on Render. The active phase authority (V5)
re-hashes 471 retained raw schedule files at load. 468 of them are under
git-ignored paths (`artifacts/**`, `backend/mlb/exports/cleanroom_v1`), so they
were never deployed. The endpoint first consulted the authority in `4fe80cef`
(2026-09-22). Since then, every enabled request for a date with durable rows
has failed on Render. The evidence has never been deployable.

Resolved in two steps. First, a missing-evidence load returns `200` with no
rows and `unavailable_status: PHASE_AUTHORITY_EVIDENCE_UNAVAILABLE`. Second,
by owner decision on 2026-10-19, the endpoint reads the authority in
snapshot-only mode. It checks the committed hash chain but not the raw bytes.
See `docs/contracts/mlb_phase_authority_snapshot_only_read_v1.md`. All other
consumers keep full verification. Open items:

- **Snapshot-only path confirmed live** at `c1769536`. The earlier deploy of
  `3a421bb5` failed on a module-level sqlalchemy import. The next response
  was `503 MONEYLINE_PHASE_AUTHORITY_INVALID:849815:GAME_PHASE_ABSENT`.
  849815, the 2026-10-19 ALCS game CLE @ TB, is the date's only row. It was
  admitted locally through the runtime overlay and is not in V5. V5 holds
  only 849816 and 849817, through 2026-10-18. Such rows are now withheld in
  `excluded_rows`, so the date returns `200` with no rows.
- **V6 child activated (2026-10-19, `6e7e3ff1`; live on Render after the next push).** V6 adds the 18 retained
  postseason gamePks missing from V5, including 849815: 4 ALCS, 4 NLCS,
  10 Division Series. It has 2,954 rows, 35 postseason, through 2026-10-20.
  See `docs/contracts/mlb_2026_postseason_authority_v6/`. `--validate` passes
  under full raw-byte verification. Tests show the proposed selector serves
  849815 on the snapshot-only read. Activated in the main checkout and
  committed; it reaches Render with the operator's next batch push. The V5 validator now reports
  `GOVERNED_CHILD_VALID_SUPERSEDED` instead of failing once V6 is selected.
  `test_25` now uses a synthetic absent gamePk, so it no longer depends on
  849815 being absent.
- **DB hash chain (2026-10-20, branch `claude/mlb-phase-authority-db-chain`).**
  New postseason games reach the hosted read after the morning run, with no
  code push. See "DB hash-chain extension" in
  `docs/contracts/mlb_phase_authority_snapshot_only_read_v1.md`. HMAC signing
  was dropped at the operator's direction, so there is no key to manage.
  1. Done 2026-10-20: the operator applied
     `backend/mlb/sql/migrations/20261020_mlb_phase_authority_db_chain.sql`
     in the SQL editor. All six checks in
     `20261020_mlb_phase_authority_db_chain_verify/` matched:
     - `proppadia_api` has `SELECT` only.
     - `proppadia_mlb_ingest` has `SELECT` and function `EXECUTE` only.
     - `anon` and `authenticated` have no access.
     - The function is `SECURITY DEFINER`, owned by `postgres`, with
       `search_path=pg_catalog`.
     - RLS is on and both triggers exist.
     - The table has 0 entries.
  2. Done 2026-10-20: the operator applied
     `20261020_mlb_phase_authority_db_chain_keyless.sql`. All five checks in
     `20261020_mlb_phase_authority_db_chain_keyless_verify/` matched:
     - The signature columns are gone.
     - Only the 6-argument function exists. It is `SECURITY DEFINER`, owned
       by `postgres`, with `search_path=pg_catalog`.
     - Only `proppadia_mlb_ingest` can execute it.
     - `proppadia_api` has `SELECT` only and ingest has no `INSERT`.
     - RLS is on, both triggers exist, and the table has 0 entries.
  3. Merged into local main (`e2473979`). The daily hook
     `bin/mlb_public_game_moneyline_daily_hook.sh` now sets
     `MLB_PHASE_AUTHORITY_CHAIN_PUBLISH=1` alongside the existing
     restricted-ingest flag. `MLB_INGEST_DATABASE_URL` is already in
     `backend/.env`. Its log line reports `phase_chain_publication`.
     Pushed and live on Render 2026-10-19.
     - `GET /api/mlb/game-predictions?game_date=2026-10-19` serves 849815
       (Guardians @ Rays, `LEAGUE_CHAMPIONSHIP_SERIES`, no excluded rows).
     - 2026-10-18 serves 849817.
     - `phase_authority_extension.status` is `DB_CHAIN_VERIFIED` with 0
       entries. The hosted login reads the table, and the chain head is the
       V6 anchor.
     - The first chain entry is expected from the next morning run that has
       a postseason game newer than V6.

  Until then, the per-game-day committed child below remains the route.
- **Open, before 2027 Opening Day: the phase authority and DB chain cover
  2026 only.** `phase_authority_db_chain.json` pins `supported_season: 2026`
  and the V6 anchor, and the snapshot chain is rooted in the 2026 V1 anchors.
  2027 games will be withheld on the hosted page until a governed 2027
  snapshot root and a new chain id or anchor are committed.
- **Fallback: one committed child per postseason game day.** Follow
  "Per-game-day committed children (fallback)" in the same contract. Each
  push is one paid Render rebuild.
- **Stale archived-baseline tests:**
  `test_public_game_prediction_baseline_v1::test_17_api_test_on_renders_rows`
  sends archived baseline rows to the certified adapter. The adapter rejects
  them (`PUBLIC_PREDICTION_MODEL_VERSION_MISMATCH`), so the test gets `503`.
  `test_20` expects `45.51%` to be absent from the panel. Both fail with or
  without the evidence and are unrelated to the phase authority.

## Off days stopped the daily refresh (2026-10-21)

- Status: **FIXED 2026-10-21**.
- Defect: on a day with no MLB games, `build_mlb_predictions_wide.py` exited
  "no wide rows produced", the guard passed the failure through, and the
  refresh stopped at step 2 with code 2. Everything after it was skipped,
  including the prior day's reconciliation (`mlb-full-slate-performance` and
  the actual-wager compare). The All-Star break hit the same failure: the
  15-game 2026-07-12 slate has no `execution_vs_model/2026-07-12`. On
  2026-10-20 the one-game 2026-10-19 slate was skipped the same way.
- Fix: an empty official schedule is certified as `VALID_EMPTY_SLATE` and the
  guard skips it, extending the existing late-slate and BvP no-work exits
  (MLB Slate Output Contract). Tests in
  `backend/mlb/tests/test_mlb_morning_workflow_active_health.py`.
- 2026-10-19 catch-up (2026-10-21, read-only database access): finalized data
  was already present (198 model-training prop rows, 47 player-stat rows).
  `mlb-reconcile-prospective-lineage-outcomes` created the 10-19 sidecar with
  35 resolved and 0 unresolved. `mlb-full-slate-performance` wrote 0 rows
  because there is no 10-19 `mlb_slate_output.csv`, the same result as the
  normal 10-17 and 10-18 runs while no qualified MLB model writes slate
  output. The actual-wager compare is skipped (`NO_QUALIFIED_MLB_MODEL`), as
  on 10-18.
- 2026-07-12 (All-Star break, 15 games): the off-day failure also skipped the
  next morning's blank-only PA refresh, so all 319 batter rows had NULL
  `plate_appearances` and every game failed the per-game completeness gate
  (`STAT_MISMATCH`). On 2026-10-21 (operator-approved) the dry run of
  `mlb-refresh-player-pa MLB_PA_ONLY_MISSING=1` matched 319 rows with 0
  conflicts with populated values, and the real run filled 319 NULLs
  (`writes_applied=319`, rolling PA rows updated 319). 14 of 15 games now pass.
- Game 824814, player 668942 (Josh Rojas) was stored with 0 hits; the official
  feed (sha256 d795ac5d…59b0eb) shows a 2nd-inning single and a 6th-inning
  fielding error, i.e. 1 hit. Restricted writers cannot change populated
  values, so on 2026-10-21 the operator ran owner SQL in the Supabase editor:
  `player_stats` hits/singles/total_bases 0 → 1, and the three dependent
  training rows regenerated with the deterministic synthetic line rules (hits
  1/1.5/under/win, singles 1/0.5/over/win (was loss), hits_runs_rbis
  2/1.5/over/win). Guarded, one-row-each SQL, verify and rollback are under
  `artifacts/analysis/model_development/mlb_player_stats_scoring_correction/2026-10-21/`.
  Verified afterwards: completeness check passes all 15 games.
- 2026-07-12 reconciled: `mlb-full-slate-performance` wrote 2,189 reconcile
  rows; 2,078 graded picks went 1,327-751 (63.86%, ROI −2.32%).
- **Closed 2026-10-21:** player 668942's 30 `player_derived_stats` rows
  (2026-07-12 to 2026-09-27) were recomputed with the existing scoped writer
  `insert_mlb_stat_derived._refresh_player_game_derived_stats` through the
  restricted ingest login (operator-run). A rolled-back preview showed exactly
  30 rows changing, and only the hits, singles, total_bases and
  hits_runs_rbis rolling columns (d7/d15/d30). Verified: on 2026-07-12, d7/d15/d30
  hits are 0.4286/0.4667/0.5 (were 0.2857/0.4/0.4667).
- **Closed 2026-10-21, no change by design:** the `streak_*` fields on later
  training rows cannot be rebuilt. `_get_streak` reads
  `mlb.player_streak_profiles`, a mutable current-state table that keeps no
  history, so a past row's streak is the snapshot taken when it was written.
  Re-running the writer would find no anchor before those dates and blank the
  streaks, so they are left as written. Frozen past predictions are unaffected.

## prod12 tracking needed the removed owner login (2026-10-21)

- Status: **FIXED 2026-10-21**.
- Defect: `mlb-prod12-track-daily` (`mlb_pipeline_log.py` → `mlb_pipeline_check`)
  failed with `DATABASE_URL/SUPABASE_DB_URL not configured` on every run since
  the owner login was removed on 2026-10-19. `check_mlb_hits_expectation_sources.py`
  and `report_mlb_prop_coverage.py` used the plain `pg_fetchone`/`pg_fetchall`,
  whose fallback is the owner URL. The step is nonblocking, so the refresh
  still exited 0.
- Fix: both import the existing research opt-in readers
  (`pg_fetch*_mlb_research_readonly as pg_fetch*`), the pattern 21 MLB readers
  already use. Both queries ran through the research login before the change.
  Covered by `READERS` in `backend/tests/test_mlb_research_readonly_routing.py`.
- Noted, not fixed (pre-existing): `backend/tests/test_shared_mlb_prop_coverage.py`,
  `test_shared_mlb_prediction_flow_audit.py` and
  `test_shared_assistant_handoff_bundle.py` import from a `backend.scripts`
  package that no longer exists; the MLB suite has 193 other failing or
  erroring tests, unchanged by this fix.

## MLB test baseline restored (2026-10-21)

- Status: **DONE 2026-10-21**. Run from the main checkout, the MLB suite went from
  46 failures and collection errors to 5 (1,559 passed): `backend/mlb/tests`,
  `backend/tests/test_mlb_*`, `test_shared_mlb_*`, `test_shared_assistant_handoff_bundle`.
  Every fix updates a test to an intended, dated code change, or pins a frozen
  study to the inputs it was written against; no production behavior changed
  except the two frozen validators below.
- Fixed:
  - Stale `backend.scripts` imports: modules moved to `backend/mlb/scripts` and
    `backend/nhl/scripts` in d1a1b9e3 (2026-02-21). Twelve files now collect;
    six of their tests were updated to changed signatures and names (b7db0eda).
  - Phase-overlay tests assumed the Division Series was new to the committed
    chain. They now use the postseason-free V1 base (`load_v1_authority()`) or a
    synthetic bound receipt (3aa328cd).
  - Aged dates and authority versions: ops brief pinned to V4, Hits pilot stale
    window, roster freshness, close-date forensic reads its committed report
    (5eacefec). The frozen phase-eligibility dry run and the Hits pilot validator
    now load V1, matching their recorded identity. The dry-run test writes its
    evidence to a temp folder instead of rewriting the tracked
    `docs/contracts/mlb_2026_training_phase_eligibility_dry_run_v1/dry_run_report.json`.
    The V1 dry run reproduces that committed report byte-for-byte (b51603d9).
  - Test doubles updated to the current code (a6e45e88): lazy sqlalchemy
    (c1769536), `load_retained_schedule_projection` (7d9d0a1d), research-login
    reads (b2d823b6), ISO lineage timestamps (73160edf), the `runs_rbis` alias lane
    and batched event-level odds (20ed04e1), the 4-value phase join, and
    `RuntimeScheduleAuthority` repository paths (5aa8d108). The totals refit is
    compared within 1e-12, because refits drift in the last bit (~4e-17).
  - Archived public baseline tests 17 and 20 now assert the certified-model
    behavior from ac08937c (29e56b8c).
  - Totals studies check the shadow-store hash they recorded instead of the live
    `totals_shadow_v1.sqlite3` (5eb2a068).
- Tripwires left failing on purpose (frozen code pins):
  - `test_mlb_2026_versioned_file_phase_authority_v1::test_agreement_v4_and_network_database_boundaries_unchanged`:
    `capture_mlb_market_strong_agreement_live_v4.py` changed 2026-10-10 and 2026-10-19.
  - `test_mlb_hits_active_package_manifest_reconciliation_v1`: 3 files changed
    since the 2026-08-23 freeze.
  - `test_totals_count_feature_structural_repair_comparison_v1` (2 tests) and
    `test_totals_remove_park_history_depth_direct_location_defect_v1::test_outputs_are_complete_and_protected_state_is_unchanged`:
    their manifests pin `bin/proppadia_mlb_refresh_daily.sh`, which changed
    afterwards (2026-10-17 to 2026-10-19 routing and skip fixes).
- Open, not fixed:
  - 163 MLB tests fail only in a git worktree, because the `artifacts/` evidence
    they read is git-ignored. This is the MLB analog of NHL P2.19.
  - Run on its own, `test_mlb_training_phase_eligibility_dry_run_v1.py` imports
    `backend/supabase` instead of the installed library. pytest prepends
    `backend/` to `sys.path` for the `mlb` package. In the full suite the real
    library is already imported, so it passes there.
  - The close-date forensic's gap game 823490 now has a retained feed (dated
    2026-09-28) under `artifacts/analysis/mlb/player_stats_completeness`, and one
    of its source manifests changed after the report was frozen. The committed
    report is unchanged; a rerun would no longer list 823490 as a gap.


## 2027 off-season model building: pitcher props first (2026-11-20)

- Status: **OPEN — phase 1 (decide and audit) started 2026-11-20.** Operator: "start
  with the pitcher props." No predictive output changes:
  `backend/mlb/config/model_authority.json` stays `NO_QUALIFIED_MLB_MODEL` until a
  model passes a review the operator approves.
- Goal (operator, 2026-11-20): every 2026 shadow, test and analysis reached the same
  conclusion: the model's W/L record could not return ROI. First make the model as
  good as the market; once it is, find where it differs from the market and use
  those differences to challenge it. 2026 ran out of season before getting far.
- Evidence it starts from: 2026 prop models had worse Brier scores than BetOnline
  on Hits (0.2448 vs 0.2391, n=7,564), Total Bases (0.2539 vs 0.2456, n=6,114) and
  Pitcher Strikeouts (0.2548 vs 0.2441, n=80)
  (`artifacts/analysis/model_development/mlb_prop_betonline_predictive_parity_benchmark_v1/2026-08-14`).
  Moneyline log5 positive-EV picks returned -4.4% against Pinnacle; RAW Totals tied
  its baselines with an under-forecast bias.
- Approach: the NHL recipe (count models, HGB Poisson on strict-prior inputs; graded
  by log loss against the median no-vig price on two-sided lines; shadow first;
  promotion only on operator approval).
- Phases:
  1. Late Nov to early Dec: markets (pitcher strikeouts first, then outs and hits
     allowed); success criteria written before training (champion-challenger spec
     §10-11); audit of prop-line coverage by book and month; training data check.
  2. December: strikeout count model trained on 2022-2025, tested on the 2026 season
     against the lines; then outs and hits allowed. The starter skill/workload lane's
     `MODELING_READINESS_DECISION_DUE` (71 slates) is decided here, as groundwork for
     outs and hits allowed.
  3. January: freeze candidates; daily pipeline dry run before spring training.
     Moneyline and Totals stay parked unless new evidence appears.
  4. Spring training to May: live shadow (spring games test the pipeline, not the
     model); promotion review on the pre-written criteria.
- 2027 spring training and Opening Day dates are not recorded in the repo yet.
- Batter Hits and Total Bases are revisited only after pitcher props show parity.
- Phase 1 audit, 2026-11-20 (scratch `tmp/mlb_k_line_audit.py`, read-only):
  - Prop lines in `backend/mlb/exports/odds_history` (592 dates, 2024-03-28..2026-10-29),
    pregame quotes only (2024-25 files have no capture time; each market's
    `last_update` before first pitch is used). Corrected 2026-11-20 by the diligence
    check below: these are one midday snapshot a day, not closing prices.
    Pitcher strikeouts, two-sided lines quoted by 2+ books: about 2,000-2,500 a month
    in 2024 and 2025 (2-3 books median, about 190 pitchers a month); 2026 April-May
    mostly one book, June on 5-6 books, August-September thin (about 150-280). Outs
    from 2024-08; hits allowed all three seasons. BetOnline quotes strikeouts (12,511
    rows) and outs; Pinnacle is not in the prop history.
  - Training data: Retrosheet pitcher box scores 2022-2025 complete; 2026 from game
    feeds through 09-22; Statcast pitch level 2022..2026-07-27 (August-September 2026
    not pulled).
  - Consequence: the first strikeout test can train on 2022-2024 and test on the full
    2025 season against two-sided lines without any new data; 2026 April-July is a
    second out-of-sample check.
- Success criteria, approved by the operator 2026-11-20 before any training:
  1. Parity: on 2025 two-sided strikeout lines (2+ books), the model's log loss is no
     worse than the market's median no-vig price (95% date-clustered interval of the
     difference includes zero or is below it).
  2. Beats the market: that interval is entirely below zero.
  3. Confirmation: the same holds on 2026 April-July lines.
  4. Only then the differences study (where model and market disagree; whether those
     plays won more than their price). No calibration layer. A miss is recorded as
     VALID_NO_IMPROVEMENT and diagnosed before anything else is tried.
- Data rule (operator 2026-11-20): complete every data backfill before any build.
  For NHL the source had to be revisited more than once; once the dataset is built
  it grows slate by slate, not from history. Get everything needed first.
- Backfill run 2026-11-20 (operator: "Run the free pulls and November's pitcher odds now"):
  - Statcast 2026-07-28..09-28: 21 chunks validated; 2021 season: 62 chunks (one empty,
    the All-Star break). StatsAPI final feeds 2026-07-28..09-28: 836 games.
  - Normalized tables rebuilt to `backend/mlb/data/external/normalized/v2/` (2021-2026;
    4.28M pitches, 1.10M plate appearances, 14,572 games; 2026 now 2,428 games with
    pitching and lineups). Retrosheet seasons map to game_pk only where matched (2021:
    1,995 games, the same share as 2022-2025 in v1). `v1` is unchanged.
  - Odds API historical, pitcher strikeouts/outs/hits allowed, closing snapshot (first
    pitch minus 60 min), 10 books: 2026-03-25..05-31 and 07-28..09-27, 1,734 calls,
    1,723 with lines (mean 9.2 books; 12 HTTP 404), about 51,000 credits; balance
    24,624 on 11-20 (resets to 100k on the 1st; NHL needs about 1,000 a day).
  - Morning lines are available from the historical endpoint: a 10:00 ET snapshot
    (2026-05-15) returned 9 books at morning prices. Credit plan by month: December
    batter hits, total bases, hits+runs+RBIs, strikeouts (about 66,000) or morning
    pitcher snapshots (about 50,000), operator to choose; January list (batter runs,
    RBIs, singles, doubles, walks; pitcher walks, earned runs) kept but likely not run.
  - Remaining before the strikeout build: none for the approved criteria (2024-25 lines
    in the local odds history, 2026 now filled).
- Strikeout count model, first build 2026-11-20 (operator: "Start the build";
  `backend/mlb/scripts/research_mlb_pitcher_strikeouts_count_model.py`, output
  `artifacts/analysis/model_development/mlb_pitcher_strikeouts_count_model/2026-11-20/`):
  HGB Poisson (NHL SOG recipe) on 14,570 starts 2022-2024; 24 strict-prior inputs
  (pitcher K/BF windows, workload, whiff/CSW/chase, velocity, rest, opposing starting
  nine's K rate vs hand, park). Market: 35,151 two-sided strikeout lines (2+ books),
  34,178 matched to a start (151 names unmatched).
  - Result: **VALID_NO_IMPROVEMENT** (criterion 1 not met). Log loss x1000, model minus
    market, main line: 2025 +14.4 [7.4, 21.1] (4,661 lines; market 0.6876, model 0.7020,
    rate x workload baseline 0.7244); 2026 April-July +6.3 [0.0, 12.9]; 2026
    August-September +11.2 [1.6, 21.3]. Every line: 2025 +12.9 [7.5, 18.1].
  - Diagnosis: on 2025 main lines the model's P(Over) is 2.5-3 points below the actual
    Over rate in every market-probability bucket (model 0.467, actual 0.492, market
    0.494); the market tracks results within about 1 point. About half is level
    (lined starts averaged 4.83 strikeouts vs 4.75 predicted), the rest the Poisson
    shape at half-point lines; overall dispersion is about 1.0.
  - Next (operator to choose; nothing run): model batters faced and strikeouts per
    batter faced separately (strikeouts as a binomial on batters faced; the workload
    part also serves outs), and train on regular starters with an opener/bulk flag.
- Two-part structure, 2026-11-20 (operator: "Yes, try it"; same script): batters faced
  (HGB Poisson mean, out-of-fold residual spread by predicted-mean fifth) x strikeouts
  per batter faced (HGB rate weighted by batters faced, binomial), plus a start-share
  input (strictly prior share of appearances that were starts).
  - Result: **VALID_NO_IMPROVEMENT**. Main line, x1000 vs market: 2025 +14.4 [7.3, 21.2];
    2026 April-July +4.2 [-1.8, 10.4]; August-September +14.9 [4.7, 25.5]. The shape fix
    worked (2025 mean P(Over) 0.482 vs actual 0.492; first model 0.467) but log loss did
    not move.
  - Diagnosis: the model is directionally informative but overconfident. 2025 main lines
    by model-minus-market fifth: model 14 points below market -> actual 0.468 vs market
    0.493; model 12 points above -> actual 0.513 vs 0.494. Logistic of the outcome on both
    logits: market 0.805 (se 0.153), model 0.145 (se 0.072): the model adds information
    beyond the market, at about one-seventh of the confidence it shows. Model-market
    correlation 0.49.
  - Next (operator to choose; nothing run): audit the largest disagreements for data
    problems (wrong or opener starter, return from injury, pitch limits); regularize the
    model (longer windows, larger leaves) to cut overconfidence. Blending with the market
    is the calibration-like step that needs operator approval.
- Disagreement audit, 2026-11-20 (operator: "Audit disagreements"; scratch
  `tmp/mlb_k_disagree.py`, 2025-26 main lines):
  - The larger the model-market gap, the more often the start is workload-uncertain:
    15+ point gaps vs under 5: first three starts of the season 28% vs 13%, last-3
    pitch count under 70 13% vs 4%, no prior season 18% vs 12%, opener-length
    outings 5% vs 2%. The largest gaps are openers and bulk relievers (Cole Sands,
    DL Hall), returns from long absences (River Ryan 772 days, Ohtani 663), debuts and
    relievers converted to starting (Perkins, Ashcraft, Patrick), and short planned
    final starts. The market's line (1.5-2.5) already prices these; the model does not
    see them.
  - Defects found: (a) a debut or converted starter gets start share 0 or missing, so
    the batters-faced model predicts a reliever's 9-13 batters for a listed starter;
    (b) long absences are read as ordinary rest; (c) one- and two-start windows drive
    extreme rates (Yesavage's second start: rate 0.10 after a 0.45 debut).
  - Split, two-part model minus market x1000: 2025 workload-uncertain starts (38%)
    +19.9 [7.7, 32.3], established starters +10.7 [4.1, 17.2]; 2026 April-July +3.8
    [-6.6, 14.2] and +4.4 [-2.7, 11.9]. Workload explains the larger part of the gap,
    not all of it.
  - Proposed (operator to choose): fix (a)-(c) in the inputs (no new data); pull MLB
    transactions 2021-2026 (injured-list placements and activations, call-ups; free
    StatsAPI) under the backfill-first rule, for return-from-injury and role inputs.
- Pull, fix, rebuild, 2026-11-20 (operator: "Pull, fix, rebuild"):
  - Transactions: `backend/mlb/scripts/acquire_mlb_statsapi_transactions.py`, 2021-01..
    2026-10, one file per month under `backend/mlb/data/external/statsapi/transactions/`
    (about 300-5,000 a month).
  - Rebuild (same script, inputs `FEATURES3`): defects (a)-(c) fixed (start share over
    the last 10 appearances, pitches of the last appearance, rest capped at 30 with a
    long-absence flag, last-3/5 windows missing under 3 earlier starts with the count)
    and transaction inputs (days since injured-list activation and the stint length,
    days since a recall or selection; same-day moves count).
  - Result: **VALID_NO_IMPROVEMENT**, no change. Main line x1000 vs market: 2025 +14.7
    [7.7, 21.7]; 2026 April-July +4.7 [-1.3, 10.8]; August-September +16.4 [7.6, 25.4].
    2025 workload-uncertain starts +23.2 (two-part +20.8), established +9.5 (+10.5).
  - Reading: the inputs were not the limit. In the training season (2024) the model is
    39 x1000 better than the market, out of sample 14 worse: the model fits noise, and
    its gaps from the market (sd 9 points) are about seven times what the outcomes
    support. Next (operator to choose): regularization chosen on an inner validation
    season (fit 2022-2023, validate on 2024 lines), then refit 2022-2024 and test 2025
    once.
- Diligence before any tuning, 2026-11-20 (operator: "are you rushing to tuning before
  diligence?" then "Run the checks"; scratch `tmp/mlb_k_diligence.py`,
  `tmp/mlb_k_quote_age.py`):
  1. Outcome: strikeouts counted from Statcast plate appearances match official box
     scores on 98.4-98.7% of starts (Retrosheet 2022-2025 where matched, StatsAPI 2026);
     the misses are `strikeout_double_play`, which the plate-appearance `strikeout` flag
     leaves at 0 (about 125 a season; starts average 0.016 strikeouts low). A real but
     small defect (about a third of the 1.7% level gap); to fix in the next build.
  2. Market: the 2024-25 local history is one snapshot a day (last update 14:00-22:00
     UTC). Each book's last quote before first pitch is a median 6.8 hours old (10%:
     2.8 h, 90%: 10.3 h), so 2025 is graded against a midday line, not the close; the
     2026 backfill is the close, so 2026 windows mix both. Over and Under always come
     from the same update; 54 same-update price conflicts; names: only Luis Castillo and
     Luis Ortiz are ambiguous and both match their starts.
  3. Simple models are worse, not better (2025 main line, x1000 vs market): Poisson GLM
     on seven inputs +18.6 [11.8, 25.7]; shrunk rate x expected batters faced, binomial,
     +37.9; boosted two-part +14.4. The boosted model earns its complexity.
  4. Era: training on 2023-2024 only (pitch clock) is no better: two-part +17.8, GLM
     +18.3.
  - Correction to the previous reading: not overfitting. Every model, the simple GLM
    included, differs from the market by the same amount (sd 9.5-9.7 points on 2025
    main lines), so tuning would not close the gap. The market holds information none
    of these inputs carry; the model's disagreements still add to the market
    (logistic 0.145, se 0.072). Candidate sources already in hand (operator to choose):
    pitch quality from pitch physics (velocity, movement, extension, spin by pitch
    type), team and manager workload norms, home-plate umpire, catcher framing; plus a
    morning-line grade so 2025 and 2026 compare like with like.
- Pitch quality, 2026-11-20 (operator: "Pitch quality first"; same script, inputs
  FEATURES3 + six stuff inputs). Per-pitch whiff and called-plus-swinging-strike models
  from physics only (type, velocity, movement, spin and axis, extension, release point
  mirrored for left-handers, same-side matchup, differences from the pitcher's fastball
  in the game; no location), each season fitted on the two previous seasons (800,000
  pitches sampled); averaged over earlier games: season to date, last 3 starts, prior
  season. Coverage 95% of starts (prior season from 2023). Strikeout double plays now
  count (diligence check 1), which moves every grade slightly.
  - Result: **VALID_NO_IMPROVEMENT**. Main line x1000 vs market: 2025 +16.0 [9.2, 22.7]
    (same-run rebuild +15.9); 2026 April-July +3.5 [-2.1, 9.5]; August-September +8.7
    [-0.2, 17.6].
  - The stuff inputs carry signal but no new signal: 2025 starts after 5 or more starts,
    correlation with the start's K/BF: expected whiff 0.26 vs observed whiff 0.33,
    season K/BF 0.35. What stuff predicts, the results-based rates already hold.
  - Pattern across all builds: 2025 (midday local lines) about +14 to +16; 2026
    April-July (2026 snapshots plus the closing backfill) +3.5 to +6, interval
    including zero. The two seasons are graded against different market times, so the
    gap between them cannot be read yet.
- 2025 closing lines (operator 2026-11-20: "Yes, closing 2025"): Odds API historical,
  pitcher strikeouts only, first pitch minus 60 minutes, 10 books. Pulled 2026-11-20 to
  the 20,000-credit floor: 2025-03-27..05-01, 466 games (balance 20,008). **Resume on
  or after the 2026-12-01 reset** (resumable, skips saved games; about 1,960 games,
  about 19,600 credits):
  `./bin/python backend/mlb/scripts/acquire_mlb_oddsapi_historical_player_props.py --start 2025-03-27 --end 2025-09-28 --markets pitcher_strikeouts --snapshot close --credit-floor 30000`
  Then regrade 2025 against these closing lines (all builds) before any new inputs.
- Matchup test, 2026-11-20 (operator: "the market has matchup awareness that we are
  unable to tap ... bvp pvb was not the answer"; then "Run the test";
  `backend/mlb/scripts/research_mlb_strikeout_matchup_test.py`, output `matchup_test/`).
  Batter whiff per pitch by group (fastball, breaking, offspeed; strictly prior, shrunk
  with 300 pitches) against the pitcher's strictly prior group usage and expected whiff;
  per start over the opposing starting nine: `matchup_edge` = this arsenal's expected
  lineup whiff / the same lineup against a league-average mix. Coverage 99% of main lines.
  - Test 1 (does the market price it): market minus model (logit) on matchup_edge, per
    sd: 2025 -0.010 (se 0.007), 2026 April-July -0.034 (0.005). The market does not lean
    toward arsenal matchups; if anything slightly away.
  - Test 2 (does it help the model): +0.35 x1000 vs the pitch-quality model in 2025
    [-2.5, 3.2], +0.40 in 2026 [-2.3, 3.4]. No gain.
  - Test 3 (anything left): outcome on market logit and matchup_edge: 2025 -0.011 (se
    0.030), 2026 -0.083 (0.033). No usable edge; the 2026 sign is the wrong way for a
    matchup effect.
  - Found instead: the opposing lineup's overall strikeout rate against the pitcher's
    hand. Market minus model falls 0.10 logit per sd of it (se 0.006): the model leans on
    it harder than the market does. Outcome on market logit plus that rate: +0.059 per sd
    (se 0.020, 2025-2026; 2025 +0.069, 2026 +0.047), on the model logit +0.028 (se
    0.021). Overs against high-strikeout lineups win more than the market prices; the
    model already weights this about right. A candidate difference for the step-4 study,
    not a rule; the model's own logit coefficient (0.27 in 2025, 0.60 in 2026) shows its
    overconfidence again.
- Workload vs rate split, 2026-11-20 (operator: "doesn't address what the market has
  that we don't"; then "Run the split"; `backend/mlb/scripts/research_mlb_strikeout_workload_split.py`,
  output `workload_split/`). The same books' pitcher-outs line gives the market's workload:
  the batters-faced centre whose outs distribution (model spread, outs = 0.70 x batters
  faced) matches its no-vig P(Over). Hybrid = the pitch-quality model's strikeout rate
  with the market's workload. 6,743 starts with both main lines (2025 only from July).
  - Log loss x1000 vs market, model then hybrid: 2025 (1,481) +12.2 [2.0, 22.8] then
    +7.2 [-2.7, 16.0]; 2026 (4,300) +5.2 [0.1, 10.1] then +2.3 [-2.3, 6.8]. The market's
    workload closes 41% (2025) and 55% (2026) of the gap and puts the hybrid within
    noise of the market. The workload difference explains 15-19% of the variance of
    logit(market) - logit(model).
  - Where the workload comes from: by market-minus-model batters faced (2025-26), when the
    market expects 1.5-3 fewer batters it is right (actual 21.1, model 22.5, market
    20.6; 3+ fewer: 17.4, 21.0, 16.7); when it expects more, the truth sits between
    (actual 22.9, model 22.1, market 24.1; partly the fixed 0.70 conversion, which runs
    0.3 batters high on average). The market's edge on workload is knowing about short
    outings before the game (limits, health, role), as the audit found.
  - Reading: about half of what the market has is workload, concentrated in short
    outings; the other half is on the strikeout rate and is not yet identified.
- Hits-allowed miss anatomy, 2026-11-20 (operator: "last season the pipeline captured
  predicted vs actual hits allowed ... understanding what contributed to over and under
  misses might be a good starting point"; `backend/mlb/scripts/research_mlb_hits_allowed_miss_anatomy.py`,
  output `artifacts/analysis/model_development/mlb_hits_allowed_miss_anatomy/2026-11-20/`).
  The hits-environment pipeline's last pregame row per starter (snapshots 2026-06-17..
  09-27; the earlier backfill was not pregame and is excluded), joined to the start's
  Statcast plate appearances: 1,956 starts, 1,696 with a line.
  - The pipeline's expectation: MAE 1.78 hits vs the line's 1.69; it averaged 0.25 hits
    below the line and 0.21 below actual; on the right side of the line 50.2% of the
    time (no skill against the line).
  - Each miss = workload ((actual - expected batters faced) x expected hits per batter;
    expected batters faced from the strikeout work's workload model) + contact amount
    (balls in play beyond the league share, at the league expected-hit value) + contact
    quality (Statcast expected hits beyond that) + luck (hits - expected hits). Share of
    miss variance: luck 40%, contact quality 34%, contact amount 13%, workload 12%.
  - Over-misses (426, 2+ more hits): +3.3 = workload 0.25 + amount 0.40 + quality 1.29 +
    luck 1.39; 1.1 fewer strikeouts than expected; 1.04 home runs (vs 0.70 typical).
    Under-misses (309): -3.1 = workload -0.59 (19.2 batters vs 21.6 expected) + amount
    -0.39 + quality -0.96 + luck -1.14; 0.7 more strikeouts. Strikeout shortfall vs
    contact amount: correlation -0.76.
  - Reading: about 40% is batted-ball luck no model will predict; the predictable part
    is contact quality (34%), then strikeouts (through contact amount) and short
    outings, both already central to the strikeout work. Hits allowed should be built
    on the strikeout and workload pieces, with contact quality as its own input.
- Minor-league pitching backfill, 2026-11-20 (operator: "Pull minor-league data"; the
  biggest model-market gaps are debuts, young pitchers and starts without a prior MLB
  season; the challenge system demotes umpire and framing, operator 2026-11-20).
  `backend/mlb/scripts/acquire_mlb_statsapi_minor_league_pitching.py` (free StatsAPI,
  resumable), under `backend/mlb/data/external/statsapi/minor_league_pitching/`:
  - Season totals, AAA/AA/High-A/Low-A, 2018-2026 (no 2020 season): 32 files, about
    850-1,500 pitchers per level and season.
  - Game logs for same-season call-ups (an MLB start in 2022-2026 and minor-league
    innings that season, rehab included): 1,711 pitcher-season-level files, 14,583 games,
    so minor-league work counts only before each MLB start.
  - Coverage: 74-86% of MLB starts have the pitcher in the minors within the prior three
    seasons; of the 3,473 starts without a prior MLB season, 88% have prior-season and
    95% prior- or same-season minor-league data.
  - Next (done below): minor-league strikeout and workload priors (level-adjusted) as inputs, then
    regrade; the 2025 closing-line regrade still waits for the 12-01 credit reset.
- Minor-league priors added and regraded, 2026-11-20 (operator: "Add and regrade"):
  VALID_NO_IMPROVEMENT. `backend/mlb/scripts/research_mlb_strikeout_minor_league_priors.py`,
  output `artifacts/analysis/model_development/mlb_pitcher_strikeouts_count_model/2026-11-20/minor_league_priors/`.
  - Inputs, all strictly before the game: two previous seasons' minor-league K/BF,
    walks/BF, batters per start, sample size and start share; same-season game logs
    before the MLB date (K/BF, batters per start, last appearance's pitch count, days
    since); the shrunk K/BF anchored on the minor-league rate instead of league average.
  - Level translation chained through adjacent levels, seasons up to 2024 (1,039-1,181
    pitcher pairs per step); K/BF to MLB: AAA 0.81, AA 0.68, High-A 0.59, Low-A 0.51.
    A first run with direct level-to-MLB ratios rested on 1-6 pitchers below AA and was
    replaced; its 2025 gain (-4.3) did not survive the fix.
  - Main lines, log loss x1000 vs market (pitch-quality model -> with minor-league inputs):
    2025 +16.0 -> +13.5 (change -2.5, CI -5.8 to +1.0); 2026 Apr-Jul +3.5 -> +5.6;
    2026 Aug-Sep +8.7 -> +9.4. Starts without a previous MLB season: 2025 +36.6 -> +37.6;
    2026 Apr-Jul -5.3 -> -4.8. Batters-faced error unchanged (2.52).
  - Diagnosis: the no-MLB-history gap is a 2025 effect, not missing information. Those
    starts went over 54% (market 49%, model 46%) in 2025, while the same groups favoured
    the model in 2024 (-26.5) and 2026 (-4.8). It is split between debuts (+35.2, 50
    pitchers) and veterans back from a full-season absence (+39.2, 21 pitchers); Woodruff
    and Ohtani alone are about a third of the 2025 sum, and the gap sits in the quarter
    of starts where model and market differ most (+139). Minor-league records cannot
    tell the model about Ohtani's ramp-up or a returning veteran's leash.
  - Kept as research inputs; not in any build. The 2025 closing-line regrade still waits
    for the 12-01 credit reset.
- Line timing and outing length, 2026-11-20 (operator: midday vs close will not differ
  much; most starters are pulled in the 5th-6th). Scratch `tmp/mlb_k_close_vs_midday.py`.
  - Same starts, same line, midday quote vs closing backfill (pitch-quality model, main
    lines): 2025 Mar 27-May 1, 879 starts: model minus midday +10.0, minus close +10.6;
    2026, 1,938 starts: -1.3 vs -0.7. Close and midday differ by 0.5 points on average
    and grade the same (close minus midday -0.6 both years). The midday 2025 grades stand;
    the 12-01 closing pull is confirmation, not a correction.
  - Starter's last inning, 2023-2026: 1st-3rd 8-11%, 4th 9-11%, 5th 26-29%, 6th 35-36%,
    7th 14-17%, 8th+ about 3%.
  - Gap to market by when the starter left (2025-26 main lines with an outs line, model
    without the market's workload): 4th or earlier -1.6 (933 starts), 5th-6th +4.4 (3,787),
    7th or later +23.7 (1,061; 62% of the total gap). The market's batters faced for the
    deep starts is 23.7 vs the model's 23.2 (actual 25.9); with the market's workload the
    7th+ gap drops to +5.2. Split by outcome, so descriptive: the market's edge is
    spotting who will go deep, not who will leave early.
- Leash test, 2026-11-20 (operator: "Run the test"): VALID_NO_IMPROVEMENT, and the
  "deep starts" reading above is corrected. `backend/mlb/scripts/research_mlb_strikeout_leash_test.py`,
  output `.../mlb_pitcher_strikeouts_count_model/2026-11-20/leash_test/`; scratch `tmp/mlb_deep_auc.py`.
  - Inputs, strictly before the game: pitcher share of last 10 starts reaching the 7th and
    100 pitches, most pitches in last 5, pitches per batter (last 5, season), season share
    reaching the 7th; fielding team's starters season to date (share reaching the 7th,
    pitches, batters faced) and previous season; bullpen relief pitches day before and
    three days before. Coverage 92-100%.
  - Main lines, log loss x1000 vs market (pitch-quality model -> with leash inputs):
    2025 +16.0 -> +14.5 (change -1.5, CI -4.5 to +1.4); 2026 Apr-Jul +3.5 -> +5.3;
    Aug-Sep +8.7 -> +9.8. Starts that reached the 7th: 2025 +27.1 -> +29.8, 2026 Apr-Jul
    +23.8 -> +23.9; predicted batters faced for them unchanged (23.2; actual 25.9).
  - Pregame separation of starts reaching the 7th (AUC): model 0.674 / 0.663 (2025 / 2026),
    with leash 0.683 / 0.667, market outs line 0.687 / 0.697. Close; the market's workload
    is more spread (sd 1.56-1.88 vs 1.30-1.50 batters).
  - Correction: by the market-minus-model workload difference (2025-26, fifths), the
    market is right at the short end, not the deep end. Where the market is lowest
    (model 22.5, market 21.0) the actual is 21.3; where it is highest (model 22.2, market
    24.0) the actual is 22.9, nearer the model. The 7th-inning split above was by outcome
    and mostly reflects pitchers going deep because they were striking batters out.
  - The short-outing edge is not explained by our flags: of the lowest fifth, 757 of
    1,157 starts have no injured-list return, call-up, thin history, relief role, low
    last pitch count or first start of season, and there the market (21.5) still beats
    the model (22.9; actual 21.7). Untested pregame candidates: the opposing lineup's
    patience (pitches per plate appearance, walk rate; our opponent inputs are strikeout
    rates only) and announced pitch limits (news, not in our data).
- Lineup patience test, 2026-11-20 (operator: "Test lineup patience"):
  VALID_NO_IMPROVEMENT. `backend/mlb/scripts/research_mlb_strikeout_lineup_patience.py`,
  output `.../mlb_pitcher_strikeouts_count_model/2026-11-20/lineup_patience/`.
  - Inputs: the opposing starting nine's pitches per plate appearance and walks plus hit
    by pitch per plate appearance, strictly prior, vs the pitcher's hand, same recipe as
    the opponent strikeout rate (order-weighted and plain means).
  - Patience barely moves workload: from the least to the most patient lineup fifth
    (3.82 -> 3.97 pitches per PA), batters faced 22.2 -> 21.7 and pitches 84.1 -> 86.0;
    patient lineups also strike out more (correlation with opponent K rate 0.37).
  - Main lines, log loss x1000 vs market: 2025 +16.0 -> +15.6 (change -0.4, CI -3.0 to
    +2.0); 2026 Apr-Jul +3.5 -> +2.6; Aug-Sep +8.7 -> +12.9. Where the market expects the
    shortest outings the model's batters faced barely moves (2025: 22.7 -> 22.6; market
    21.5, actual 21.5). Lineup patience is not the market's short-outing information.
  - Operator question, same day: do high-strikeout pitchers last longer? Barely. By
    pregame K rate fifth (2023-26), batters faced 21.9 (lowest) vs 22.3 (highest), while
    pitches rise 83.4 -> 88.9 (3.81 -> 3.99 per batter); the pitch count caps the gain.
- Workload caps test, 2026-11-20 (operator: "Test workload caps"): VALID_NO_IMPROVEMENT.
  `backend/mlb/scripts/research_mlb_strikeout_workload_caps.py`, output
  `.../mlb_pitcher_strikeouts_count_model/2026-11-20/workload_caps/`.
  - Inputs, strictly prior, in batters faced (MLB + minor leagues): this season before the
    game (minor-league game logs included), last season, the highest earlier season (MLB
    from 2021 only, so veterans' pre-2021 highs are missing), ratios to both, pace to the
    season's end against the high, and day of season. Coverage 95-100%.
  - Descriptive (2023-26): past the earlier high, starts shorten a little (100-120%: 21.6
    batters; over 120%: 21.1; under 100%: 21.8-22.0), and recent starts already show it
    (last-5 average 21.9-22.4), which the model has.
  - Main lines, log loss x1000 vs market: 2025 +16.0 -> +15.0 (change -1.0, CI -4.1 to
    +2.1); 2026 Apr-Jul +3.5 -> +3.2; Aug-Sep +8.7 -> +9.5; 2025-26 Aug-Sep +14.7 -> +15.2.
    Where the market expects the shortest outings: 2025 -10.6 (CI -20.9 to +0.2), not
    repeated in 2026 (Apr-Jul +3.9, Aug-Sep +2.1).
  - Four workload input sets now tested (minor-league priors, leash, lineup patience,
    caps), none closes the gap. The market's short-outing information is not in data we
    hold; announced limits and team news are the remaining explanation.
  - For reference, the workload split's hybrid (our strikeout rate, the market's outs-line
    workload) already meets criterion 1 on starts with an outs line: 2025 +7.2 [-2.7, 16.0]
    (1,481 starts), 2026 +2.3 [-2.3, 6.8] (4,300). Using the market's workload is a design
    choice for the operator, not adopted.
- Source of the market's workload difference, 2026-11-20 (operator: what don't we hold,
  pitchers or batters? news and limits matter less in today's game except soreness and
  injury). Scratch `tmp/mlb_wl_source.py`, `tmp/mlb_wl_game_part.py`; 5,781 starts 2025-26
  with an outs line; difference = market batters faced minus the model's (sd 1.23).
  - By grouping (split-half r, share of variance between groups): pitcher-season 0.77 /
    38%; team-season 0.79 / 11%; opponent-season 0.73 / 7%; park 0.72 / 6%. Out of half,
    pitcher + team + opponent effects explain 28%; without the pitcher 12%.
  - Is it right? Actual minus model batters faced on the pitcher's usual market difference
    (other half) and the game's departure from it: 0.37 (se 0.07) and 0.70 (se 0.05). The
    pitcher-level part is mostly reputation (aces longer: Skubal, Skenes, Gilbert, Woo;
    back-end and Rockies arms shorter: Sugano, Lorenzen, Gordon) and is right only about a
    third of the way; the game-to-game part is mostly right.
  - Game-to-game, within pitcher-season, per sd: the opposing offense's wOBA (strict prior,
    team, half last season) moves the market -0.22 batters and actual -0.12 (se 0.05); the
    model has no opponent hitting input (its opponent inputs are strikeout rates). Last
    appearance's pitch count: market -0.15, actual -0.31 (the model underweights it). Park:
    market -0.04, actual +0.18 (hitter parks add batters per inning). These explain 9% of
    the game-level market difference.
  - Reading: batter side, and it is data we hold but do not use: opposing lineup hitting
    quality. Next test: lineup wOBA / expected wOBA vs the pitcher's hand (strict prior,
    order-weighted) and a park run factor as workload inputs.
- Lineup hitting and park test, 2026-11-20 (operator: "opposing lineup hitting quality is a
  matchup item, test"; "look at pitchers parks"): VALID_NO_IMPROVEMENT.
  `backend/mlb/scripts/research_mlb_strikeout_lineup_hitting.py`, output
  `.../mlb_pitcher_strikeouts_count_model/2026-11-20/lineup_hitting/`.
  - Inputs, strictly prior: opposing nine's wOBA and expected wOBA vs the pitcher's hand
    (opponent-K recipe, order-weighted and plain); game park wOBA factor, mean of up to
    three previous seasons (2026: SEA 0.918, CLE 0.962, SF 0.967 ... BOS 1.039, COL 1.122);
    the pitcher's own home park factor.
  - Main lines, log loss x1000 vs market: 2025 +16.0 -> +14.8 (change -1.2, CI -4.0 to
    +1.5); 2026 Apr-Jul +3.5 -> +3.2; Aug-Sep +8.7 -> +13.6 (worse, CI +1.2 to +8.8).
    Where the market expects the shortest outings, 2025 again improves (-10.4, CI -20.1
    to -1.4) and 2026 does not (Apr-Jul +2.3, Aug-Sep +6.1). Top-fifth lineups: no gain.
  - Workload by park, batters faced (actual / model / market): Rockies starters 2025
    22.2 / 22.0 / 21.4, 2026 Apr-Jul 22.2 / 22.2 / 21.3; at Coors 2025 22.8 / 22.1 / 21.8;
    pitcher's parks 2025 22.2 / 22.4 / 22.9, 2026 Apr-Jul 22.8 / 22.7 / 23.3. The market
    shortens Rockies and Coors starts and lengthens pitcher's-park starts more than
    happens; the model is closer. A workload difference in the model's favour, for the
    differences study once parity is reached (Rockies starters 2026 Apr-Jul: model beats
    the market, -19.5 log loss, 96 starts, CI includes zero).
  - The opposing-offense effect is real but small (0.12 batters per sd) and does not move
    the grade. Five workload input sets tested; none reaches parity on 2025.
- Parity before 2025, 2026-11-20 (operator: "where is parity for seasons prior to 2025?").
  Scratch `tmp/mlb_k_2024_oos.py`. Market lines exist for all of 2024 (4,688 main lines),
  none earlier. 2024 is in the 2022-24 training seasons, so its -40.9 is in-sample. The
  pitch-quality two-part model refitted on 2022-23 only, main lines, x1000 vs market:
  2024 +16.2 [10.2, 22.4] (Apr-Jul +17.8, Aug-Sep +12.6); 2025 +16.2; 2026 Apr-Jul +8.0;
  Aug-Sep +12.1. With 2022-24 training: 2025 +16.0, 2026 Apr-Jul +3.5 [-2.1, 9.5], Aug-Sep
  +8.7.
  - 2025 is the typical out-of-sample year, not an outlier: two full seasons graded out
    of sample sit at +16. Parity has been met only on 2026 Apr-Jul with the newer fit;
    the extra training season helped 2026 (+8.0 -> +3.5) but not 2025.
  - In-sample vs out-of-sample on 2024 differ by about 57 points: the boosted model fits
    its training seasons far better than new ones, so in-training windows are never
    evidence.
- Walk-forward retrain, 2026-11-20 (operator: 2024 is not without issue, "it should be
  retrained ... we aren't losing anything by starting over"). Real progress, criterion 1
  still not met. `backend/mlb/scripts/research_mlb_strikeout_walk_forward.py`, output
  `.../mlb_pitcher_strikeouts_count_model/2026-11-20/walk_forward/`.
  - Protocol: each season graded only by a fit on earlier seasons (2024 <- 2022-23,
    2025 <- 2022-24, 2026 <- 2022-25; 2025 had never been in a 2026 fit). Settings chosen
    on 2024 log loss alone, then 2025 and 2026 held out. Inputs unchanged (FEATURES3 +
    pitch quality), same two-part structure, no calibration layer.
  - 2024 selection (vs market x1000): current settings +16.2; 15 leaves/100 per leaf
    +11.8; 7/100 +11.1; 7 leaves, 200 per leaf, learning rate 0.03, 300 trees, L2 10
    +10.2 (chosen); 4/200 +10.9; 4/400 +12.8; 2-leaf additive +13.0.
  - Held out, main lines (chosen | current | simple baseline): 2025 +11.2 [4.7, 17.6] |
    +16.0 | +36.8; 2026 +1.5 [-3.0, 5.9] | +4.1 | +33.0 (Apr-Jul +1.5 [-4.1, 7.2],
    Aug-Sep +1.5 [-5.9, 9.0]). 2026 reaches parity for the whole season; 2025 does not.
  - Memorizing shrinks: in-sample minus out-of-sample on 2024 from about 57 points to
    about 21 (-11.3 vs +10.2).
  - The five workload input tests and the hybrid were run with the old, overfitting
    settings; they need re-running under this protocol before their verdicts stand.
- Retrained through 2026, 2026-11-20 (operator: "shelve the tests and retrain through 2026
  then restart tests if needed"). `research_mlb_strikeout_walk_forward.py --final` fits the
  chosen settings (7 leaves, 200 starts per leaf, learning rate 0.03, 300 trees, L2 10) on
  all 24,284 starts 2022-2026 and saves
  `.../walk_forward/candidate_2022_2026.joblib` (git-ignored; regenerate with the command;
  sha256 in `candidate_2022_2026_manifest.json`). Fitted means match actuals (batters
  faced 21.869 vs 21.869; K per batter faced 0.2182 vs 0.2184). Candidate for 2027, NOT
  QUALIFIED: criterion 1 (parity on 2025) is not met; its evidence is the walk-forward
  grades. The five input tests are shelved; restart them under the walk-forward protocol
  if needed.
- Training history length, 2026-11-20 (operator: how is parity with 2025 reached?).
  Scratch `tmp/mlb_k_history_length.py`, chosen settings, x1000 vs market: 2025 from
  2 seasons +13.2, 3 seasons +11.2; 2026 from 2 seasons +4.8, 3 +3.0, 4 +1.5. Each added
  season is worth about 1.5-2 points; 2026 is also an easier year (+4.8 from two seasons
  vs 2025's +13.2). History alone would need several more seasons to close 2025's +11;
  normalized v2 starts in 2021 (2022 is the first season with a prior season), Statcast
  exists from 2015.
- Backfill 2018-2020, 2026-11-20 (operator: "Backfill 2018-2020"; 2020 and 2021's special
  conditions are agreed special situations).
  - Statcast (`acquire_mlb_statcast_chunks.py`, 3-day chunks, free): 2018 724,452 pitches
    (63 chunks), 2019 735,090 (65), 2020 264,262 (23); all validated, largest chunk
    14,358 rows (cap 25,000). Raw about 1.0 GB under `statcast/raw/2018-2020`.
  - StatsAPI transactions 2017-10 to 2020-12 (`acquire_mlb_statsapi_transactions.py`).
  - Platform rebuilt to `backend/mlb/data/external/normalized/v3/` with
    `--first-retrosheet-season 2018` (344 s): 6.0 M pitches, 1.54 M plate appearances,
    20,330 games. Every 2021-2026 table partition has the same row count as v2; v2 is kept
    for the results recorded on it.
  - Box-score check, starters matched to Retrosheet (about 83-84% match by exact game;
    doubleheaders stay candidates, as in 2021): strikeouts exact on 100% of matched starts
    2018-2021, batters faced exact on 96.0-97.4% (mean +0.03).
  - Seven-inning doubleheaders: Retrosheet `gameinfo.innings` = 7 on 111 games in 2020 and
    121 in 2021 (none 2022). To flag in the build.
  - Agreed use (operator 2026-11-20): 2020 is history only (prior season for 2021), never
    training rows; 2019 is tested as added training and kept only if 2024 and 2025 improve;
    2018 serves as 2019's prior season.
  - Storage: research reads only `normalized/`. Raw Statcast 2018-2026 (1,732 files,
    3.97 GB) copied 2026-11-20 by the operator to the external drive at
    `/Volumes/ACASIS 1/proppadia_mlb_external_backup_v1/statcast/raw/` (`diff -rq` clean)
    and removed locally. To rebuild the platform, copy it back:
    `rsync -a --partial --stats "/Volumes/ACASIS 1/proppadia_mlb_external_backup_v1/statcast/raw/" backend/mlb/data/external/statcast/raw/`
    (macOS rsync has no `--info=progress2`; the older backup note's "NO NAME" volume is not
    mounted on this Mac).
- Added-history test, 2026-11-20 (operator: "Run the 2019 test"): VALID_NO_IMPROVEMENT;
  training stays 2022 onward. `backend/mlb/scripts/research_mlb_strikeout_history_2019.py`
  (inputs rebuilt on v3, pitch quality scored from 2019 via the new
  `STUFF_FIRST_SEASON` setting, default 2022 unchanged), output
  `.../mlb_pitcher_strikeouts_count_model/2026-11-20/history_2019/`; scratch
  `tmp/mlb_history_2019_only.py`. Walk-forward chosen settings; 2020 and the 414 seven-inning
  doubleheader starts (2020: 178, 2021: 236) never train.
  - x1000 vs market (A 2022+ | B 2021+ | C 2019 + 2021+ | D 2019 + 2022+):
    2024 +11.3 | +10.7 | +9.1 | +9.2; 2025 +11.5 | +11.1 | +10.3 | +11.6;
    2026 +1.7 | +3.3 | +2.6 | +2.0.
  - Paired against A: D (2019 alone) 2024 -2.1 [-4.5, 0.3], 2025 +0.1, 2026 +0.3; B (2021)
    2026 +1.6 [0.1, 2.9], worse; C 2024 -2.2, 2025 -1.1, 2026 +0.9, all three seasons -0.8
    [-2.1, 0.5]. The agreed rule (keep 2019 only if 2024 and 2025 improve) is not met by
    2019 alone; every change is within about 2 points and none closes 2025.
  - On v3 the A grades move slightly from the v2 retrain (2024 +10.2 -> +11.3, 2025
    +11.2 -> +11.5, 2026 +1.5 -> +1.7): 2022's pitch-quality model now also learns from
    2020. Within noise; the 2022-2026 candidate stays as fitted on v2.
  - 2018-2020 stay as history (prior seasons, pitch-quality fits); more seasons are not
    the route to 2025 parity.
- Input retests under the walk-forward protocol, 2026-11-20 (operator: "Re-run input
  tests"). `backend/mlb/scripts/research_mlb_strikeout_input_retests.py`, output
  `.../mlb_pitcher_strikeouts_count_model/2026-11-20/input_retests/`. Each shelved input
  set added to the walk-forward model (chosen settings, 2022 to the season before), inputs
  from each test's own builder on v2; base reproduces the retrain exactly (+10.2 / +11.2 /
  +1.5).
  - x1000 vs market, 2024 | 2025 | 2026 | pooled; then paired minus base, pooled:
    minor-league priors +9.4 | +8.4 [2.2, 14.7] | +0.2 | +6.1; -1.6 [-2.7, -0.5], better
    in all three seasons (2025 -2.7 [-4.7, -0.8]). VERDICT REVERSED: an improvement.
    Workload caps +8.3 | +11.0 | +1.9 | +7.1; -0.6 [-1.3, +0.2] (2024 only). Leash +0.6,
    lineup patience +0.4, lineup hitting + park +0.2: no gain (stand). All five together
    +9.2 | +8.4 | +0.8 | +6.2; -1.5, no better than minor-league priors alone.
  - Reading: under the old, memorizing settings the minor-league gain was hidden; the
    regularized model uses it. Criterion 1 still not met (2025 +8.4, interval above zero).
  - Candidate refitted with the minor-league inputs, 2026-11-20 (operator: "Refit the
    candidate"): `research_mlb_strikeout_walk_forward.py --final --minor-league` fits the
    chosen settings on all 24,284 starts 2022-2026 with FEATURES3 + pitch quality +
    MILB_FEATURES (56 inputs) and saves `.../walk_forward/candidate_2022_2026_milb.joblib`
    (git-ignored; sha256 in its manifest). Fitted means match actuals (batters faced
    21.869; K per batter faced 0.2182 vs 0.2184). It supersedes `candidate_2022_2026`
    (kept for comparison). NOT QUALIFIED: 2025 +8.4 [2.2, 14.7]. The minor-league inputs
    are built by `add_minor_league_inputs` in the minor-league script, shared by the retests
    and the final fit.
- Hybrid check on the candidate, 2026-11-20 (operator: "Run the hybrid check"; "you need a
  lot more convincing to make me side with it's a news thing"). The news reading is
  withdrawn. `backend/mlb/scripts/research_mlb_strikeout_hybrid_check.py`, output
  `.../mlb_pitcher_strikeouts_count_model/2026-11-20/hybrid_check/`. Walk-forward candidate
  (chosen settings + minor-league inputs), starts with a main strikeout line and a main
  outs line (2+ books each).
  - Model alone vs market, x1000: 2024 +1.8 [-9.6, 14.4] (962), 2025 +2.0 [-7.5, 11.7]
    (1,481), 2026 -0.2 [-4.8, 4.4] (4,300), pooled +0.5 [-3.4, 4.6]. Parity in every season.
    Swapping in the market's workload: pooled -1.2; workload error model 2.52 vs market
    2.51 batters. On these starts our workload is as good as the market's.
  - The 2025 gap (+8.4 on all main lines) sits in starts without an outs line. Our 2024-25
    history captured outs lines only from August 2024 / July 2025; in those same months
    (2024-25 Aug-Sep): with an outs line +3.0 [-4.8, 11.2] (2,248 starts), without +23.1
    [6.9, 41.5] (678). Starts the books post no outs line for are irregular: actual batters
    faced 20.0 vs 22.6, under 15 batters 12% vs 3%, no prior MLB season 29% vs 18%,
    call-up within 30 days 22-32% vs 9-11%, injured-list return 18-21% vs 9-11%, relief role
    11-20% vs 1-3%; strikeout line 4.35 vs 5.00.
  - Reading: the books withhold the outs line where the workload is uncertain (openers,
    bulk and spot starts, call-ups, returns), and the remaining gap is there. On regular
    starts the model is at parity. 2024-25 March-July cannot be classified (no outs lines
    in our capture); Odds API `pitcher_outs` history for those months would complete it.
- DECISION 2026-11-20 (operator: "Regular starts, move on"): strikeout parity is defined on
  regular starts, those the books post an outs line for (2+ books); the walk-forward
  candidate meets it 2024-2026. Irregular starts (no outs line) are excluded from betting;
  at use time the outs-line capture is the pregame filter. Next: the differences study on
  regular starts.
- Differences study, regular starts, 2026-11-20 (approved plan step 4).
  `backend/mlb/scripts/research_mlb_strikeout_differences.py`, output
  `.../mlb_pitcher_strikeouts_count_model/2026-11-20/differences/`. Walk-forward candidate
  probabilities (hybrid check rows); discovery 2024-25 (2,443 starts), confirmation 2026
  (4,300); cut points and segments fixed on discovery.
  - The model's lean is right but about twice too strong. Market error in the model's
    direction (y - market, signed by model - market): discovery +3.9 points [1.8, 6.0],
    2026 +2.6 [1.2, 4.0]; by disagreement fifth in 2026 (mean gap 1.1 / 3.4 / 5.8 / 9.0 /
    14.7 points): +0.7 / -1.2 / +2.5 / +6.0 [2.6, 9.3] / +8.0 [3.7, 12.4]. The model's own
    log loss stays level with the market (2026 -0.2) because it overshoots.
  - Information beyond the market (measurement only, nothing adopted): logistic y ~
    logit(market) + logit(model) on discovery gives weights market 0.47 (se 0.27), model
    0.46 (se 0.13); scored on 2026 it beats the market by -2.6 x1000 [-4.7, -0.4]. That is
    criterion 2 out of sample, but only through a blend, which is a calibration-type layer
    needing operator approval.
  - Segments (lineup and pitcher strikeout fifths, line level, hand, home/away, Rockies,
    Coors, lean direction): none confirmed in 2026; the edge is general, not in a pocket.
    The earlier Rockies workload lead did not hold for strikeout lines (discovery +41.0,
    2026 -14.9, both intervals include zero).
  - W/L of the model's side, half-point lines, all regular starts (two-sided): discovery
    54.4% (2,443), lean 6+ points 54.6% (1,195); 2026 52.8% (4,300), lean 3+ 54.3%
    (2,862), lean 6+ 57.1% (1,716); the no-vig market priced the model's side at 50.3-50.6%.
    Measurement, not a staking rule.
- Walk-forward blend test, 2026-11-20 (operator: "Approve blend test" -- a test; nothing
  adopted). `backend/mlb/scripts/research_mlb_strikeout_blend_test.py`, output
  `.../mlb_pitcher_strikeouts_count_model/2026-11-20/blend_test/`. Weights fitted only on
  earlier seasons (2025 <- 2024, 2026 <- 2024-25); graded on regular starts' main lines.
  - Primary (shrink toward the market, logit p = logit market + w x (logit model - logit
    market), fitted on regular starts): w 0.44 (2025), 0.43 (2026). Minus market x1000:
    2025 -2.9 [-7.0, 1.4] (1,481), 2026 -2.9 [-4.9, -0.9] (4,300), pooled -2.9 [-4.9, -1.1];
    the model alone +2.0 / -0.2 / +0.3. Criterion 2 (beats the market) is met on 2026 and
    pooled; 2025 alone has an interval crossing zero.
  - Other forms agree: shrink fitted on every main line (w 0.23-0.24) pooled -2.2 [-3.2,
    -1.2], 2025 -2.3 [-4.4, -0.1]; three-parameter logistic -2.1 to -2.3 pooled.
  - W/L of the blend's side, regular starts 2025-26 (half-point main lines, all two-sided):
    all 53.4% (5,781); lean 2+ points 55.3% (3,094); lean 4+ 56.7% (1,337). All books
    (best two-sided price on the side) break-even 52.0-52.2%. BetOnline two-sided: all
    53.3% (4,880, break-even 53.6%), lean 2+ 55.1% (2,635, 53.8%), lean 4+ 57.1% (1,152,
    53.7%). By season, lean 4+: 2025 56.3% (423), 2026 56.9% (914); BetOnline 55.9% / 57.8%.
    The best-of-ten-books price is a line-shopping ceiling; 2025 quotes are midday, 2026
    closing.
  - The blend is a calibration-type layer: tested with approval, NOT adopted. The cause
    behind it is the model's overconfidence on its departures from the market (about
    twice too large); fixing that in the model is the alternative to adopting the layer.
- Overconfidence diagnosis and fix, 2026-11-20 (operator: "Fix overconfidence first").
  `backend/mlb/scripts/research_mlb_strikeout_overdispersion.py` (output
  `.../2026-11-20/overdispersion/`), scratch `tmp/mlb_k_overconf_diag.py`,
  `tmp/mlb_k_departure_split.py`.
  - Means against outcomes are right: walk-forward slopes of actual on predicted, all
    starts 2024-26: strikeouts 0.98-1.04, rate 0.99-1.03, batters faced 0.98-1.05.
  - Spread was too narrow (a real defect): given actual batters faced, strikeouts vary
    1.19x the binomial; full predictive variance 1.08-1.13x short. Fixed in the predictive
    distribution: beta-binomial given batters faced, intra-start correlation from
    leave-one-season-out rate predictions on the training seasons (rho 0.0082-0.0093).
    Variance ratio now 0.93-0.98. Effect on regular starts: -0.4 x1000 [-0.9, +0.1]
    pooled (2025 -0.9); the blend weight it needs barely moves (0.48 -> 0.49). Width is
    not the overconfidence.
  - The departure from the market, split (regular starts 2024-26, market-implied rate from
    the K line at the outs line's workload): actual minus market-expected strikeouts on
    the model's workload difference 0.19 (se 0.11) and on its rate difference 0.56 (se
    0.07); per season rate 0.64 / 0.64 / 0.50. Where the model's workload differs from the
    market's it is mostly noise; where its rate differs it is right a little over half way.
  - Reading: against outcomes the model is calibrated; the shortfall exists only relative
    to the market. Its own information on the rate is real but noisier than the market's,
    which is what a forecast combination weights (and why the blend weights come out near
    one half). There is no further model-internal defect found to fix; combining with the
    market is forecast combination, not masking a defect. Operator's decision.
- REWIND POINT 2026-11-20 (commit c5d80a41; operator: "keep investigating. we can always
  rewind back to this point"). State: walk-forward candidate (chosen settings +
  minor-league inputs, `candidate_2022_2026_milb`) at parity on regular starts 2024-26;
  shrink blend toward the market (w about 0.44, fitted on earlier seasons) beats the
  market -2.9 [-4.9, -1.1] pooled 2025-26, blend side lean 4+ points 56.7% (1,337);
  beta-binomial width fix tested. The blend is NOT adopted; to return here, adopt
  `research_mlb_strikeout_blend_test.py`'s primary form. Investigation continues on the
  model's rate information (its rate departures are right about 56% of the way).
- Rate investigation, 2026-11-20. Scratch `tmp/mlb_k_rate_departure_where.py`;
  `backend/mlb/scripts/research_mlb_strikeout_rate_model.py` (output `.../2026-11-20/rate_model/`).
  - Where the rate departures hold (coefficient of actual minus market-expected
    strikeouts on the rate departure; 1 = fully right; regular starts 2024-26): April 0.98
    (se 0.20), May 0.60, June 0.44, July 0.32, Aug 0.57, Sep 0.49; a pitcher's first 0-4
    starts 0.88 (0.16), later 0.48-0.49; with or without a prior MLB season 0.55 / 0.57;
    by lineup strikeout tercile 0.60 / 0.56 / 0.47. The model's priors (prior seasons,
    minor leagues, pitch quality) beat the market early; its edge fades as the season's
    data accumulates. Small samples are not the problem.
  - Against outcomes, per unit of each driver (rate minus the shrunk rate): recent form
    (last 5 minus shrunk) actual 0.12 (se 0.03), model 0.07, market 0.07; lineup strikeout
    rate actual 1.32 (0.09), model 1.37, market 1.04 (the market underweights lineups, as
    found earlier); pitch-quality change actual 0.12 (0.15), model 0.24, market 0.15.
  - Rate-model variants, walk-forward: rate-specific settings chosen on 2024 deviance =
    the shared settings (no change); exponentially weighted K/BF, whiff and CSW inputs
    (half-lives 3 and 8 starts): pooled +0.7 vs the candidate's +0.5, rate coefficient
    0.53 unchanged; both together +1.7, worse. VALID_NO_IMPROVEMENT: the rate model's
    settings and recency inputs are not where its departures go wrong.
- The mid-season fade, 2026-11-20 (operator: "Dig into the fade"). Scratch
  `tmp/mlb_k_fade_drivers.py`; `backend/mlb/scripts/research_mlb_strikeout_rate_ablation.py`
  (output `.../2026-11-20/rate_ablation/`).
  - Straight-line drivers explain 12% (April) and 19% (May-Sep) of the rate departure.
    The rest is right 0.96 (se 0.22) in April and 0.41 (0.08) in May-Sep. May-Sep by
    driver: velocity change 2.41 (0.54, under-used), whiff rate 0.92 (0.42), lineup
    strikeout rate 0.86 (0.24), pitch quality level 0.70 (0.50); CSW -0.92 (0.69), chase
    0.00 (0.86), minor-league anchored rate -0.32 (0.55).
  - Group ablation of the rate model (walk-forward, regular starts, x1000 vs market; change
    vs the candidate's +0.5 all / +2.9 May-Sep): without opponent lineup +15.5 (rate
    coefficient 0.53 -> 0.15); park and home +3.6; recent windows +2.6; velocity +2.4;
    pitch quality +1.5; prior season +1.4; minor leagues +1.3; season to date +0.5;
    plate discipline (CSW, chase) 0.0; role, rest and transactions -0.1. No group raises
    the mid-season coefficient when removed: the fade is not one noisy input group. CSW,
    chase and the role/rest group carry nothing for the rate and could be dropped from it.
  - Reading: the model's information is spread and the market's mid-season information
    is better; what remains specific is velocity (under-used about 2.4x). VALID_NO_IMPROVEMENT
    for the ablation; candidate unchanged.
- Velocity inputs, 2026-11-20 (operator: "Test velocity inputs"): VALID_NO_IMPROVEMENT.
  `backend/mlb/scripts/research_mlb_strikeout_velocity_inputs.py` (output
  `.../2026-11-20/velocity_inputs/`). Added, strictly prior: last appearance's fastball
  velocity, its gap to the season-to-date and previous-season means, season vs previous
  season, last-2 minus previous-3 starts, exponentially weighted (half-life 3) vs season;
  coverage 81-99%. Rate model only: pooled +0.6 vs the candidate's +0.5 (change +0.04
  [-0.95, 1.03]), May-Sep +0.09, rate coefficient 0.53 -> 0.55; in both parts the same.
  The straight-line "velocity under-used" reading does not survive as model inputs.
- Rate investigation closed, 2026-11-20: rate settings, recency, ablation and velocity
  all leave the rate coefficient at about 0.53. The model's rate information is real but
  noisier than the market's after April; combining the two (the rewind point's blend) is
  what the evidence supports.
- ADOPTED 2026-11-20 (operator: "Adopt the blend"): the MLB strikeout candidate is
  `candidate_2022_2026_milb` blended with the market, spec
  `.../walk_forward/candidate_2022_2026_milb_blend.json` (git-ignored with the candidate;
  regenerate with `research_mlb_strikeout_blend_test.py --final`).
  - Form: logit p = logit(market no-vig P(Over)) + w x (logit(model P(Over)) - logit(market)),
    w = 0.4752, fitted on all 6,743 regular starts 2024-2026 from the model's walk-forward
    probabilities (walk-forward weights were 0.441 for 2025 and 0.4345 for 2026).
  - Scope: regular starts only (the books post a pitcher-outs line, 2+ books); irregular
    starts are excluded. Market input: median no-vig P(Over) of books quoting both sides,
    hold <= 1.15, 2+ books, main line. Model distribution as graded (binomial; the
    beta-binomial width fix tested, not adopted).
  - Approval: a calibration-type layer, approved by the operator for MLB strikeouts only;
    every other model still needs its own approval.
  - Criteria (walk-forward blend, x1000 vs market): 1 parity on regular starts, met
    (model alone 2024 +1.8, 2025 +2.0, 2026 -0.2); 2 beats the market, 2025 -2.9 [-7.0,
    1.4] (interval crosses zero), pooled 2025-26 -2.9 [-4.9, -1.1]; 3 confirmation 2026
    Apr-Jul -3.0 [-5.6, -0.6], met; Aug-Sep -2.7 [-6.2, 0.7]; 4 differences study done.
  - Not production: no live pipeline consumes it yet. Before 2027 use: a live scoring path
    (pregame inputs, the outs-line regular-start filter, the market input from our own
    capture) and paper tracking.
- Credits before the 1 December reset (operator 2026-11-20: "check credits on 30 NOV and use
  remaining for mlb before reset"). Balance 2026-11-20: 20,008 (free sports endpoint);
  NHL uses about 1,000 a day, so about 10,000 is expected on 30 November. A one-time
  scheduled task (`mlb-odds-credits-nov30`, 30 Nov 09:00 local / 12:00 ET) checks the
  balance and, above 2,500, pulls 2025 pitcher-outs closing lines from 2025-03-27 onward
  down to a 1,500 floor for the rest of NHL's day:
  `./bin/python backend/mlb/scripts/acquire_mlb_oddsapi_historical_player_props.py --start 2025-03-27 --end 2025-07-31 --markets pitcher_outs --snapshot close --credit-floor 1500`
  Purpose: classify 2025 March-July starts as regular or irregular and enlarge the 2025
  sample for criterion 2 (2025 alone -2.9 [-7.0, 1.4]). The 2025 closing strikeout-line
  resume moves behind it (same-start check: closing and midday grade the same).
  - Run 2026-11-30 (scheduled task, 09:00 local): balance 12,054 -> 1,502. Pulled 2025-03-27..06-21
    complete (87 dates; 1,171 event calls, 10,500 credits for odds): 1,050 games with outs lines (mean
    6.4 books over those; 1,033 with 2+ books), 103 saved with no outs lines at first pitch minus
    60 minutes (2025-03 8, 2025-04 32, 2025-05 40, 2025-06 23; 0 credits), 18 HTTP 404 (0 credits). Stopped at the floor.
    Final line: `MLB_ODDSAPI_HISTORICAL_PROPS={"calls": 1170, "remaining": 1502, "stopped":
    "CREDIT_FLOOR remaining=1502 floor=1500", "markets": "pitcher_outs", "snapshot": "close"}`
    (after a one-game check call that is not in its count).
  - Output differs from the command above: the fetcher skips a game by `<event id>__close.json`
    whatever markets that file holds, so the planned command would have skipped the 460 games of
    2025-03-27..05-01 already saved with strikeouts only, and outs files there would have made the
    strikeout resume skip 2025-05-01 onward. Outs therefore went to
    `backend/mlb/data/external/oddsapi_historical/player_props_pitcher_outs/` with the existing
    `--out-root` option (same layout, git-ignored). The outs build must read that root. The fetcher
    itself is unchanged; open: make the skip market-aware, and until then give each separately
    pulled market its own root (also the 2024 outs pull).
  - Resume on or after the 2026-12-01 reset (2025-06-22..07-31, about 500 games, about 5,000
    credits; choose the floor for NHL's month; 404 games are asked again at no credit cost):
    `./bin/python backend/mlb/scripts/acquire_mlb_oddsapi_historical_player_props.py --start 2025-06-22 --end 2025-07-31 --markets pitcher_outs --snapshot close --credit-floor 30000 --out-root backend/mlb/data/external/oddsapi_historical/player_props_pitcher_outs`
  - DONE 2026-11-30 after the reset (operator: "on the mlb side we can gather oddsapi data since utc already passed into the
    next month"); no resume needed. 2025-06-22..07-31: 494 event calls, 4,720 credits, 489 games saved, 472 with outs lines (468
    with 2+ books), 5 HTTP 404. 2024-03-28..07-31: 1,652 calls, 15,570 credits, 1,639 saved, 1,557 with lines (1,532 with 2+
    books), 13 HTTP 404. Only All-Star-break days had no calls. Balance 99,942 -> 79,487. Same root
    (`player_props_pitcher_outs/`).
  - Month-end alert (operator 2026-11-30): scheduled task `oddsapi-month-end-credits` lists pull options on
    the 25th; the operator decides; the last day runs only what was decided (`docs/operations/oddsapi_month_end_plan.md`).
    It replaces one-off tasks like the one above.
- Pitcher outs, data before the build, 2026-11-21 (operator: "move to next in the plan").
  - Target: `backend/mlb/scripts/research_mlb_pitcher_outs_target.py` counts starter outs per
    half-inning from `outs_when_up` (outs on the bases count). Against box scores (Retrosheet
    p_ipouts 2022-25, StatsAPI 2026): exact on 99.55-99.87% of matched starts, all within one
    out (66 off by one, 1 by three); mean 15.1-15.7 outs per start.
  - Outs lines held (main line, 2+ books): 2024 Aug-Sep only (967 starts), 2025 Jul-Sep
    only (1,502), 2026 full season (4,368; mostly 14.5-17.5). Hits-allowed lines: full
    seasons 2024-2026 (about 4,400-4,600 starts a year), no backfill needed.
  - Still to backfill before the outs build (backfill before build): 2025 Mar 27-Jul outs
    lines (about 1,500 games, about 15,000 credits; the 30 Nov task covers roughly the
    first 850 games) and 2024 Mar 28-Jul 31 (about 1,600 games, about 16,000 credits), so
    about 22,000-23,000 credits after the 1 December reset. **Done 2026-11-30** (entry above); nothing
    is left to backfill for the outs build, and 79,487 credits remain for December before NHL's use.
  - Build note: `market_rows` reads backfill files for 2026 only; the outs build must also
    read the 2024-25 outs backfill (closing) alongside the midday local history.
- Hits allowed, first walk-forward build, 2026-11-21 (operator: "Start hits allowed").
  `backend/mlb/scripts/research_mlb_pitcher_hits_allowed_model.py`, output
  `artifacts/analysis/model_development/mlb_pitcher_hits_allowed_model/2026-11-21/`.
  Batters faced from the strikeout candidate's workload part; hit rate with the strikeout
  inputs plus pitcher hit, contact-quality (xBA on balls in play, hard-hit, ground-ball),
  home-run and walk rates, the opposing nine's hits and expected hits per plate appearance,
  park hits factor and fielding-team defense (hits minus expected hits per ball in play);
  coverage 85-100%. Hit-rate settings chosen on 2024 deviance: 2-leaf additive, 400 per leaf
  (11.7030 vs 11.7060 for the strikeout settings).
  - x1000 vs market (main lines, no layer), with hit inputs | without: 2024 +4.8 [0.8, 9.0]
    | +6.9; 2025 +4.3 [0.7, 8.1] | +7.4; 2026 +6.8 [2.7, 10.7] | +10.8; pooled 2025-26
    +5.5 [2.7, 8.3] | +9.1. Regular starts: 2024 +3.5 [-3.7, 10.6], 2025 +3.1 [-2.8, 9.3],
    2026 +7.4 [3.3, 11.4]. The hit inputs help (about 3.5 points) but parity is not met;
    2026 is the hardest season. VALID_NO_IMPROVEMENT against the criterion; next: diagnose
    (workload vs hit rate, as for strikeouts).
- Hits-allowed gap diagnosis, 2026-11-21 (operator: "Diagnose hits gap"). Scratch
  `tmp/mlb_hits_diag.py`.
  - Against outcomes (lined starts, walk-forward): slope of hits on predicted 0.88 (2024),
    0.98 (2025), 0.96 (2026); hit-rate slope 0.91-1.01; spread right (variance ratio
    0.97-1.00; given actual batters faced 1.02-1.07). The model runs high: predicted 5.16 /
    5.10 / 5.02 hits vs actual 5.07 / 5.02 / 4.94; its hit rate on regular starts 0.2248 vs
    the market's 0.2204; worst in September (+0.24 / +0.29 hits 2024 / 2025). League hits
    per PA are flat (0.216-0.222, 2021-26).
  - Departure split (regular starts, market workload from the outs line): workload 0.15
    (se 0.11), hit rate 0.26 (0.08); per season hit rate 0.18 / 0.51 / 0.19. Both mostly
    noise next to the market -- weaker than strikeouts (rate 0.56).
  - Actual hit rate on the model's rate and the market-implied rate together (all lined
    starts): model 0.54 (se 0.07), market 0.44 (0.05). The model carries real information
    but its departures are noisy; hits carry more luck than strikeouts (40% of last
    season's misses).
  - Candidate fixes: the level (the model about 2% high on hit rate, most in September);
    then the combination with the market, as for strikeouts.
- Hits level fix, 2026-11-21 (operator: late season is the playoff race and expiring
  contracts; "fix level"). `backend/mlb/scripts/research_mlb_pitcher_hits_level_fix.py`
  (output `.../mlb_pitcher_hits_allowed_model/2026-11-21/level_fix/`).
  - Where the excess is (scratch): hit rate +0.12 / +0.06 / +0.06 hits per start in
    2024-26; workload adds about +0.10-0.14 in September only. Starters' hits per batter
    faced 0.224 (2022), 0.228 (2023, the shift-ban season), 0.2235, 0.2233, 0.221: every fit
    trains on the high 2022-23 level.
  - Inputs added (strictly prior): calendar (day of season, league hits per PA to date),
    race (each team's win percentage to date and games left), newcomers (share of the
    opposing nine under 100 MLB PA; opponent rates shrunk toward the newcomer rate 0.205,
    estimated on 2022-23). None removes the bias (+0.07-0.12 hits); calendar -0.27 x1000
    pooled [-0.51, -0.05] and trims September (2024 +0.31 -> +0.26, 2025 +0.24 -> +0.18);
    race -0.15, newcomers +0.19, all -0.02.
  - League-relative target (hit rate as a ratio to the league starter rate to date,
    previous season as a 20,000-batter prior): bias +0.078 / +0.021 / -0.017 (pooled
    2025-26 +0.002) -- the level is fixed. Log loss: relative -0.16 pooled; relative +
    calendar -0.42 [-1.0, 0.13] (2025 -0.64 [-1.34, -0.01]); vs market 2024 +4.6, 2025
    +3.6, 2026 +6.6, pooled +5.1. September bias remains in 2024-25 (+0.22 / +0.13; the
    workload part).
  - Reading: the level was real and is fixed by the relative target, but it was a small
    part of the gap; the rest is the noisy hit-rate departures (right about 26% of the
    way). Next: the walk-forward market blend for hits, on relative + calendar.
- Hits without 2023 (shift-ban season), 2026-11-21 (operator: "did we look at results with
  2023 removed?"). `backend/mlb/scripts/research_mlb_pitcher_hits_without_2023.py` (output
  `.../2026-11-21/without_2023/`; `research_mlb_pitcher_hits_level_fix.py` now has a
  reusable `build()`). A fit needs 2+ training seasons (out-of-fold workload spread), so
  without 2023 grades 2025-26 and post-ban only grades 2026.
  - Base hit rate, x1000 vs market (bias in hits): all 2025 +4.3 (+0.077), 2026 +6.8
    (+0.072); without 2023 2025 +3.4 (+0.035), 2026 +6.7 (+0.041), pooled +5.0 vs +5.5
    (change -0.51 [-1.53, 0.51]); post-ban only 2026 +7.0 (+0.059).
  - Relative + calendar: all pooled +5.10 (bias +0.005); without 2023 +4.97 (-0.017;
    change -0.13 [-1.17, 0.91]); post-ban only 2026 +6.9.
  - Reading: dropping 2023 halves the base model's bias, as expected, but the relative
    target already removes it; neither changes the gap materially. 2023 stays in training
    (the relative target handles its level); the gap is not a training-era problem.
- Hits blend test, 2026-11-21 (operator: "Run the hits blend"; a test, nothing adopted).
  `backend/mlb/scripts/research_mlb_pitcher_hits_blend.py` (output `.../2026-11-21/blend/`;
  the strikeout blend script's `quotes()` now takes the market). Model: relative + calendar,
  walk-forward. Shrink weights fitted on earlier seasons: every main line 0.24 (2025),
  0.27 (2026); regular starts 0.25, 0.35.
  - x1000 vs market, model | blend (every-line weights): 2025 +3.6 | -0.8 [-1.8, 0.1];
    2026 +6.6 | -0.1 [-1.2, 1.0]; pooled +5.1 | -0.5 [-1.2, 0.3]. Regular starts pooled
    +5.8 | -0.2 [-1.1, 0.8]. The blend reaches parity; it does not beat the market.
  - W/L of the blend's side, 2025-26 half-point main lines: all 51.8% (8,853; best
    two-sided price break-even 52.9%); lean 2+ points 52.6% (1,890; 53.4%); lean 4+ 53.0%
    (249; 53.7%). Regular starts: 51.6% / 52.8% / 51.1% (break-even 52.9-53.7%). BetOnline
    quotes no hits-allowed lines in these feeds.
  - Reading: unlike strikeouts, the hits model's information beyond the market is small
    (weight about a quarter) -- hits carry more luck. Hits allowed reaches parity only
    through the blend and shows no edge; parked as a parity-level model. Strikeout and
    workload (outs) work carries more promise.
- DECISION 2026-11-21 (operator: "reaching parity with the market is great. when active
  remove bad wagers and you're now better than market. park hits."): hits allowed PARKED at
  parity -- relative + calendar model with the walk-forward market blend (shrink weight
  about 0.25). Operator's intent for live use: filter out bad wagers (as with the NHL watch
  and the regular-start rule). Filters to be defined before grading and tested
  walk-forward on held-out seasons, so a filter's gain is not chosen after the fact. Next
  MLB step: pitcher outs once the December outs-line backfill is complete.
- Strikeout wager filters, pre-registered, 2026-11-21 (operator: "agreed with order.
  proceed"). `backend/mlb/scripts/research_mlb_strikeout_wager_filters.py` (output
  `.../mlb_pitcher_strikeouts_count_model/2026-11-20/wager_filters/`). Discovery 2025,
  confirmation 2026; adopted only if the excluded starts have blend >= market and removing
  them helps the kept set in BOTH seasons. Base (regular starts): blend minus market -2.9
  both years; blend side lean 2+ won 54.6% / 55.6% (break-even 52.3% / 52.1%).
  - All seven REJECTED. Excluded-group blend minus market, 2025 / 2026: injured-list return
    within 30 days -5.6 / -6.4; call-up within 30 days +7.2 / -5.8; recent relief role +7.6 /
    -6.5; short last outing +9.0 / -7.9; fewer than 3 earlier starts +10.7 / -10.9; thin
    market (<4 books) none / +1.4; extreme line +2.5 / -3.9.
  - Reading: 2025 alone would have excluded four groups; in 2026 those same groups are where
    the blend beats the market most (early-season and returning pitchers, where the model's
    priors are strongest). The pre-registered rule kept us from removing good wagers. No
    strikeout filters beyond the regular-start rule.
- Live strikeout scoring path, stage 1 (replay), 2026-11-21 (operator: "agreed with order.
  proceed"). `backend/mlb/scripts/score_mlb_strikeout_blend_slate.py` (output
  `artifacts/analysis/mlb/strikeout_blend_slates/<date>/`): reads the day's live Odds API
  snapshots (`backend/mlb/exports/odds_history/<date>/odds_*.json`, the five daily captures),
  the latest pregame snapshot per event, main strikeout line and median no-vig P(Over),
  regular start = main outs line from 2+ books; applies the saved candidate (or the
  walk-forward fit) and the blend; writes the slate with lean and side.
  - Parity: 2025-08-15 replay (walk-forward fit, w 0.441) matches the research rows on all
    22 regular starts -- same main points, market and model probabilities identical, blend
    within 3e-6 (rounded w). The saved candidate (w 0.4752) runs end to end (2026-09-15).
  - CORRECTED same day (operator: "still mystified how/why captures thinned"): the capture
    did not thin. From 2026-08-06 the odds folder also holds full-game totals snapshots
    (`odds_mlb_full_game_totals__*.json`, written about 15 minutes after each player-props
    capture), matching the same `odds_*.json` pattern. "Latest pregame snapshot per event"
    then picked the totals file, which has no pitcher markets, so pitcher lines read as
    3-10 a day (2026-09-15: 6 pitchers read vs 29 in the props snapshot from 9 books). The
    scorer now takes each event's latest pregame snapshot that carries the requested markets
    (2026-09-15: 29 strikeout lines, 28 scored; 2025-08-15 parity unchanged). The scratch line
    audit (`tmp/mlb_k_line_audit.py`, source of LOCAL_LINES) has the same flaw for 2026-08-06
    onward; research is unaffected (2026 grades use the closing backfill, which carries
    strikeouts, outs and hits allowed and takes precedence; 2024-25 predate the totals files).
- Live strikeout scoring path, stage 2 (live), 2026-11-21 (operator: "Build live stage now").
  `score_mlb_strikeout_blend_slate.py` now builds inputs for unplayed starts and keeps
  paper-tracking ledgers.
  - `--inputs asof`: probable starters and posted lineups from StatsAPI
    (`schedule?hydrate=probablePitcher,lineups,team`, raw response kept with the slate); a
    placeholder start row per probable starter (zero counts) so `pitcher_inputs`,
    `transaction_inputs`, `stuff_inputs` (new `placeholders` argument) and the minor-league
    inputs compute from games strictly before the date exactly as in training; lineup
    strikeout rates as of that morning (`batter_k_rates` recipe); posted batting order, else
    the team's previous starting nine (flagged `lineup_source`).
  - Parity, 2025-08-15 built as of that morning: all 22 regular starts match the research
    rows (model identical, blend within 3e-6). Two input differences found and handled: one
    start's posted lineup differed from the first nine to bat (research used the latter;
    the posted order is the pregame truth); and the 2017-10..2020-12 transactions pulled for
    the 2018-20 backfill turned 6 "no call-up" starts into 60 days. Fixed by
    `TRANSACTIONS_FIRST_MONTH = "2021-01"` in the strikeout script (the window the
    candidates were trained on; rerunning the 2019 history test would need it overridden).
  - Ledgers (`--ledger`, `--grade DATE`, `--report`; DH-forward helpers
    `append_unique_atomic` / `exclusive_lock`): `backend/mlb/data/research/
    strikeout_blend_shadow/v1/` prediction_ledger_v1.csv (one row per start per run) and
    outcome_ledger_v1.csv (StatsAPI boxscore strikeouts, final games, idempotent), both
    git-ignored. Test in `tmp/strikeout_ledger_test`: 28 appended, 28 graded, regrade adds 0,
    boxscore strikeouts equal Statcast on 28/28; the real ledger is empty until 2027.
  - Still needed before the first 2027 slate: a daily Statcast APPEND (operator 2026-11-21:
    storage on the Mac is limited; raw history stays on the external drive) -- fetch only the
    previous day's chunk and normalize it into new pitches / plate-appearance partitions with
    the builder's per-chunk transform, so no full rebuild and no raw history on the Mac; the current month's
    transactions re-fetched daily, a scheduled run after the morning odds capture, and the
    probable-pitcher hydrate in `mlb_api_v2.fetch_schedule_by_date` if production should
    share it.
  - Found: `backend/mlb/shared/mlb_api_v2.py` `fetch_schedule_by_date` requests the schedule
    without `hydrate=probablePitcher`, so probable starter IDs can be empty (the predictions
    builder has a fail-open fallback for it). Logged, not changed.
  - Stage 2 (before 2027): inputs for unplayed games (probable starters with the hydrate;
    posted or projected lineups; a daily Statcast refresh of the normalized platform; a
    placeholder start row so strictly-prior features build the same way), and append-only
    prediction / outcome ledgers on the DH-forward pattern
    (`run_mlb_dh_forward_capture.py` / `run_mlb_dh_forward_grade.py`) for paper tracking.
  - Hosting (2026-11-29): the Render model disk was deleted (operator; `/api/health` OK after).
    Before any 2027 MLB model is served by the hosted API, choose where it loads from (for
    example a bundle shipped with the deploy or fetched from Supabase storage at start) and
    point `MODEL_DIR` there; `model_registry.py`, the `Makefile` and `bin/mlb_prod12_*` still
    default to `/var/data/proppadia/models`. See `docs/MLB Prod12 Runbook.md` (historical).

## Slow player lookups on the site (2026-12-01, deferred)

- Status: **DEFERRED, operator "Not now" 2026-12-01.** Live API, two timings each: `/api/mlb/players` 20.8 s and 13.3 s;
  MLB player profile 2.3 s and 1.4 s; NHL player profile 2.3 s and 2.4 s; NHL player list 0.5 s.
- Likely cause (query read, not profiled): the list query in `backend/domains/mlb/repository/player_repository.py` (the
  version with `player_ids_rows`) groups all of `mlb.model_training_props` twice and `mlb.player_props` once.
- Operator 2026-12-01: review NHL against MLB player research before any load-time fix (NHL Backlog P2.72).
- Found in that review: `COALESCE(prop_value, line)` looks like the actual stat, not the line, in Recent Props (whole numbers,
  "under 0"); `season_stats` and `career_stats` are empty, so those page sections never show. Not confirmed in the tables.
- History: no server-side rendering found. A `player_profiles_cache` table with a nightly job existed in 2025; its API
  was archived 2025-09-26 and the leftover scripts deleted in `a2f6ba85` (2026-02-21).
- Proposed: cache the MLB list in the API for hours and profiles (both sports) for minutes, as
  `slate_meta_service.py` does; then the query itself if the first load is still slow. No SQL needed for the cache.
