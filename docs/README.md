# Docs Index

Start here for architecture and operations context.

## Live Path Quick Answer

If the question is “what is the active runtime path right now?”:

- Repository work instructions: root [`AGENTS.md`](../AGENTS.md) is authoritative for the Python entrypoint, environment handling, network escalation, generated artifacts, and local commit/push boundaries. This index points to those rules without restating them.

- API runtime: `backend/app/*` + `backend/domains/*` (entrypoint in `backend/app/api_server.py`)
- Shared DB/runtime helpers: `backend/shared/*`
- MLB command surface: `make mlb-*` targets in `Makefile`
- NHL command surface: `backend/nhl/cli.py` and `make nhl-*` targets
- GitHub-hosted cron automation is retired. Local Mac scheduling and
  execution remain authoritative; no workflow YAML is present in the current
  checkout.
- MLB roster refresh authority: the Mac-based local MLB pipeline using
  `make mlb-roster-refresh-all`; hosted GitHub roster automation is retired.
- Governance checks:
  - `make cron-governance-check`
  - `make ops-operator-summary`
  - `make ops-operator-summary-json`
  - `make ops-operator-summary-json-compact`
  - `make ops-operator-log`
  - `make ops-operator-last`
  - `make ops-operator-incident`
  - `make ops-operator-incident-strict`
  - `make ops-daily-check`
  - `make docs-make-target-audit`

## Architecture

- `docs/PROJECT_BRIEF.md`: self-contained big-picture brief (architecture, data, status, risks) for discussions outside the codebase.
- `docs/PROJECT_DOCTRINE.md`: permanent engineering doctrine for durable features, backfills, daily sustainability, visibility, and regression monitoring.
- `docs/CANONICAL_IDENTITY_DOCTRINE.md`: official numeric identity, namespace mapping, and auditable resolution rules.
- `docs/contracts/missingness_and_zero_semantics.md`: authoritative cross-sport contract for source missingness, verified zeros, aggregation denominators, and model-layer imputation.
- `docs/contracts/database_write_isolation_plan.md`: database role separation, the NHL activation record, operator-only source corrections, and the owner-credential isolation plan and step status.
- `docs/contracts/mlb_phase_authority_snapshot_only_read_v1.md`: the public MLB game-predictions API reads the phase authority from the committed snapshot without the git-ignored raw schedule sources; every other consumer keeps full verification; it also defines the append-only DB hash chain (database objects applied; publishing not yet enabled) that adds new postseason games without a code push, and the per-game-day committed-child fallback.
- `docs/contracts/mlb_2026_postseason_authority_v6/README.md`: V6 phase-authority child (activated 2026-10-19). It adds the 18 retained postseason games missing from V5 (including ALCS 849815), with its evidence and the operator selector swap and rollback.
- `docs/contracts/mlb_2026_postseason_authority_v7/README.md`: V7 phase-authority child (activated 2026-11-04). It adds the five 2026 World Series games and completes the 40-game postseason, with its evidence, activation and rollback.
- `docs/contracts/mlb_2026_regular_season_close_and_postseason_data_plan_v1/README.md`: 2026 MLB season closeout. It covers the regular-season close (2026-09-28), the postseason closeout package (2026-11-04, `close_mlb_2026_postseason`), the offseason conditions, the LaunchAgent pause and the 2027 restart.
- `docs/operations/mlb_owner_alias_inventory_2026-10-19.md`: MLB jobs that still resolve the owner aliases, reader routing status and column needs, the applied research read grants, the restricted routes for the former owner-alias writers, and the materialized-view refresh options.
- `docs/operations/hosted_api_database_access_inventory_2026-10-19.md`: every database access the hosted Render API makes, its dedicated `proppadia_api_login` route (`PROPPADIA_API_DATABASE_URL`), the prepared grant SQL, and the Render variable cutover.
- `docs/FEATURE_COMPLETION_CHECKLIST.md`: copyable checklist for marking any feature complete.
- `docs/model_development/champion_challenger_experiment_specification.md`: cross-sport governance spec for freezing champion baselines, proposing challengers, evaluating results, and classifying promotion decisions.
- `docs/Architecture Reset Plan.md`: reset goals, phases, progress snapshot.
- `docs/Execution Plan.md`: forward execution plan derived from as-built baseline.
- `docs/As Built Snapshot.md`: current deployed/runtime as-built summary.
- `docs/Quick Commands.md`: one-screen operator cheat sheet for daily/backfill/post-deploy commands.
- `docs/Operations Command Matrix.md`: single purpose-based command matrix (local dev, pre-push, pre-release, post-deploy).
- `docs/Ops Command Shortlist.md`: minimal high-signal commands suitable for eventual Ops-page controls.
- `docs/Season Activation Runbook.md`: preseason dry run, in-season cutover, and day-0 baseline checklist.
- `docs/Prod12 Automation Runbook.md`: daily/weekly production-12 automation commands, pass criteria, and fail handling.
- `docs/Supabase Optimization Planning Note.md`: placeholder note for future measured Supabase scaling/optimization planning as live workload grows.
- `docs/Readiness Checkpoint 2026-02-24.md`: dated MLB preseason + NHL restart readiness snapshot, known caveats, and next checks.
- `docs/Runtime Surface.md`: currently served FastAPI routes and entrypoint.
- `docs/Legacy Quarantine Map.md`: backend archive/legacy move map to `backend/_legacy/*`.
- `docs/Workflow Classification.md`: current keep/suspend/archive workflow status map.
- `make phase-status-json`: machine-readable summary of the phase tracker in `docs/Execution Plan.md`.
- `docs/Cron Replacement Runbook.md`: retired hosted cron policy, local command surfaces, and isolated publication guidance.
- `docs/MLB Data-First Retention Plan.md`: MLB data-preservation-first operating policy.
- `docs/MLB Post-Phase-6 Backlog.md`: prioritized MLB work plan after Phase 6 readiness.
- `docs/Offseason Behavior Contract.md`: expected MLB/NHL empty-state behavior and strict-offseason gate policy.

## Shared Validation Lane

- `make cron-governance-check`: one-command strict governance gate for scheduled workflow inventory + path audit + NHL compat.
- `make shared-checks-offline`: cross-sport shared unit checks (`backend/tests/test_shared_*.py`).
- Included automatically by `make mlb-checks-offline` and `make nhl-checks-offline`.
- `make diagnose`: optimized local baseline (`runtime-boundaries` + `shared-checks-offline` + MLB core + NHL core) without rerunning shared checks twice.
- `make ci-offline-checks`: CI/offline baseline (same composition as `diagnose`).
- `make nhl-workflow-compat-check`: checks local NHL compatibility wrappers; it does not indicate a hosted workflow is active.
- `make docs-make-target-audit`: fails when docs reference a non-existent Make target.
- `make cross-sport-post-deploy BASE_URL=<url>`: one-command offseason-safe strict post-deploy checks for MLB + NHL.
- `docs/Roster Refresh Operations.md`: local Mac runbook for MLB/NHL full-team roster refresh, including the off-season MLB roster-only job.
- `docs/Cron Replacement Runbook.md`: record of the retired hosted cron policy and the local command surfaces.

## MLB API and Validation

- `docs/MLB Endpoint Matrix.md`: frontend caller -> MLB endpoint mapping.
- `docs/MLB API Contracts.md`: canonical MLB request/response contracts.
- Backend identity rule for MLB: keep `player_id` as source of truth in internals; names remain boundary/input UX.
- `make mlb-player-surface-checks`: focused regression lane for MLB player lookup/search/profile paths.
- `docs/MLB Smoke Testing.md`: runbooks for `make mlb-checks-*`.
- Includes scheduled market-cache warm command: `make mlb-market-cache-refresh`.
- `docs/MLB Prediction Flow Audit.md`: prepare->predict->add->grade integrity checks and source-of-truth joins.
- `docs/MLB Daily Workflow Status.md`: current MLB daily workflow handoff/status, including Patch 1B BvP and Patch 1C rolling-context lineage restoration baselines.
- `docs/MLB Season Kickoff Checklist.md`: one-command opening-day readiness bundle and execution order.
- `docs/MLB Slate Output Contract.md`: canonical model-only MLB daily slate artifact for market board + book upload consumers.
- `docs/MLB Metrics Validation.md`: metrics API-vs-DB validation details.
- MLB 2027 off-season training data (2026-11-20, MLB backlog "2027 off-season model building"): strikeout blend slate scorer and paper-tracking ledgers `backend/mlb/scripts/score_mlb_strikeout_blend_slate.py` (replay or as-of inputs, `--ledger` / `--grade` / `--report`; ledgers under `backend/mlb/data/research/strikeout_blend_shadow/v1/`); normalized external tables 2021-2026 at `backend/mlb/data/external/normalized/v2/` (`build_mlb_external_normalized_platform_v1.py --first-retrosheet-season 2021 --output-root ...`; `v1` stays as built for its frozen consumers); 2018-2026 at `backend/mlb/data/external/normalized/v3/` (2026-11-20, `--first-retrosheet-season 2018 --output-root .../v3`; 2021-2026 partitions identical to v2, which stays for the results already recorded on it); historical prop odds from `backend/mlb/scripts/acquire_mlb_oddsapi_historical_player_props.py` under `backend/mlb/data/external/oddsapi_historical/player_props/` (closing or ET clock-time snapshots; credit floor; resumable).
- `docs/MLB OpenAPI Review.md`: OpenAPI snapshot and drift process.
- `docs/openapi/openapi.snapshot.json`: OpenAPI contract snapshot.
- Season activation quick path:
  - `make season-activation-status` (phase 6 status + baseline artifact presence)
  - `make season-activation-status-strict` (gate: fails until phase 6 readiness is complete; optional `SEASON_HISTORY_MAX_AGE_HOURS=<hours>`)
  - `make season-activation-log` / `make season-activation-last` (local history tracking)
  - `make season-activation-report` / `make season-activation-report-strict` (combined status view and strict gate; optional `SEASON_HISTORY_MAX_AGE_HOURS=<hours>`)
  - `make season-baseline-check` (artifact existence check for MLB/NHL baselines)
  - `make season-cutover-ready` (strict readiness + governance gate)
  - `make mlb-season-kickoff-check BASE_URL=<url> MLB_DATE=YYYY-MM-DD`
  - `make season-baseline-capture ...` (writes day-0 baseline artifacts)

## NHL UX and Validation

- NHL model improvement loop plan: `docs/nhl/model_improvement_loop_plan.md` (parts 1–3 built; calibration deferred; SOG model review next).
- NHL Points candidate shadows (from 2026-11-16, NHL Backlog P2.58): `backend/nhl/points_candidate_shadows.py`, step `06_points_candidate_shadows` of each scheduled run (non-blocking), scores each Points capture with frozen arms (`TOTALS_PPU_2S`, `TOTALS_PPU_3S`: production inputs + PP unit from the capture's skater logs and a frozen previous-season tail + morning game lines from the daily odds captures); runner `scripts/run_nhl_points_candidate_shadows.py`, freeze `scripts/freeze_nhl_points_candidate_shadows.py` (live parity required), grader `scripts/grade_nhl_points_candidate_shadows.py --start --end`. Contract: Comprehensive Daily Capture Contract ("Points candidate shadows").
- NHL SOG candidate shadows (from 2026-11-20, first slate 2026-11-16 retrospective, NHL Backlog P2.60): `backend/nhl/sog_candidate_shadows.py`, step `07_sog_candidate_shadows` of each scheduled run (non-blocking, after step 06), scores each daily run with frozen arms (`SOG_PPU`, `SOG_TOT_PPU`: V2's features and training frame + PP unit, and + morning game lines, built as for the Points candidate shadows from the run's Points capture); runner `scripts/run_nhl_sog_candidate_shadows.py`, freeze `scripts/freeze_nhl_sog_candidate_shadows.py` (V2 refit and live parity required), grader `scripts/grade_nhl_sog_candidate_shadows.py --start --end`. Contract: Comprehensive Daily Capture Contract ("SOG candidate shadows").
- NHL Points per-minute shadow (2026-11-06 to 2026-11-16, RETIRED, NHL Backlog P2.46; frozen on PP TOI from before the P2.45 correction and superseded): `backend/nhl/points_per_minute_shadow.py`, formerly step `05_points_per_minute_shadow` of each scheduled run (removed 2026-11-16; history kept and gradable), scores each Points capture with the production inputs plus per-minute scoring rates; grade with `backend/nhl/scripts/grade_nhl_points_per_minute_shadow.py`; frozen by `freeze_nhl_points_per_minute_shadow.py`. Contract: Comprehensive Daily Capture Contract ("Points per-minute shadow").
- NHL.com projected lineups trial (2026-11-06 to 2026-11-30, NHL Backlog P2.47): `backend/nhl/scripts/collect_nhl_projected_lineups.py`, step `00_projected_lineups_trial`, first in each scheduled run so the input watch reads that run's lineups (non-blocking); saves the NHL.com projected lineups article, parses lines, pairs, goalies, scratches and injuries, and matches names to player IDs by team; output under `artifacts/operational/nhl/projected_lineups/`. Contract: Comprehensive Daily Capture Contract ("NHL.com projected lineups trial").
- NHL daily input watch: `backend/nhl/input_watch.py`, lane `input_watch` in every daily run; flags impossible or substituted inputs, Points inputs outside training range, and explains the day's biggest model-market gaps; from 2026-11-06 it opens with a short Highlights block, then role changes vs last season (ice time and power-play time, with model vs market at Points 0.5 and SOG 1.5; usage table built once per season by `backend/nhl/scripts/build_nhl_prior_season_usage.py`); report under `artifacts/operational/nhl/input_watch/`, console line `NHL_INPUT_WATCH=`, path also in each scheduled run's `summary.json` (`input_watch`) ; from 2026-11-12 it also tags players who cleared SOG 1.5 or Points 0.5 in each of their last 3 games and grades the prior tags (watch-only); from 2026-11-13 it lists each game's projected starting goalies against each team's usual starter, and top regulars missing from the projected lines, next to the moneyline model's favorite (capture contract "Input watch", "Role changes in the input watch", "Hot streaks in the input watch" and "Goalies in the input watch", NHL Backlog P2.7, P2.38, P2.44, P2.49).
- NHL PP TOI source of record (2026-11-15): NHL stats API `skater/timeonice` `ppTimeOnIce` per player-game, replacing shift-chart overlap; decision and history in `docs/nhl/pp_toi_source_integrity_2026-10-16.md`, scope and open repair steps in NHL Backlog P2.45. Repair preparation (no database writes): `backend/nhl/scripts/prepare_nhl_pp_toi_stats_api_correction.py --fetch|--build|--verify --last-date YYYY-MM-DD` writes evidence, proposal and per-month guarded UPDATE/rollback statements under `artifacts/analysis/nhl/pp_toi_stats_api_correction_2026-11-15/`, run through `execute_nhl_source_correction.py`. Daily fill: `fill_pp_toi_minutes_for_date.py` reads the stats API per game through `nhl.fill_pp_toi_minutes_from_official` once migration `20261115_pp_toi_official_fill.sql` is applied (a game the stats API has not published yet is left NULL for a later run; shift overlap only where the function is not installed). `--first-date`/`--evidence` scope a follow-up correction to new dates and a new evidence directory.
- NHL weekly model evaluation: `backend/nhl/scripts/build_nhl_weekly_model_evaluation.py --as-of YYYY-MM-DD` writes `docs/nhl/weekly_model_evaluation_<date>.md` (every model and shadow, probability quality, calibration, flagged segments; every table but W-L covers each lane's current production model only, from 2026-11-15, with retired Points models labelled in the gap table; production SOG and Points HGB also on two-sided lines only, from 2026-10-10, via `backend/nhl/two_sided_lines.py`, with results and log loss against the market's no-vig price by model-minus-market gap band and side, for production and the SOG formula shadow; since 2026-11-16 also the operator's 8rain searches (`SEARCHES`) on the current models' two-sided picks at the best price at the operator's books, with win rate beside model, market no-vig and price, ROI and the share of plays priced better than the market, `searches_vs_market.csv`, NHL Backlog P2.55) and updates the improvement log `docs/nhl/model_improvement_log.md` (state in `model_improvement_log.json`). The daily run reports whether the week's report is current (`NHL_MODEL_EVALUATION=` line and `prior_day_learning.model_evaluation` in the receipt) and builds it on Sundays (enabled 2026-10-25; switch: `enabled` in `backend/nhl/config/nhl_model_evaluation_schedule_v1.json`). Promotion, retirement and log-closing rules: `docs/nhl/model_promotion_rules.md` (adopted 2026-10-25).
- NHL plus-money price view (weekly, from 2026-11-02): `backend/nhl/scripts/report_nhl_sog_points_price_view.py --weekly-as-of YYYY-MM-DD` rewrites `docs/nhl/plus_money_price_view.md`: every graded pick of the current production SOG and Points models settled on both sides at the best quoted price before the prediction, across all books and at the operator's books (BetOnline, Novig, Kalshi, Pinnacle), for the model's underdog sides (model fair odds plus money, as 8rain's fair-odds filter at +100 or longer shows them), banded by fair odds (+100 to +129, +130 to +169, +170 to +249, +250 or longer), side and line, with a readiness count (100 positive-EV sides at the operator's books in every band) for when an evaluation is due. SOG Over 1.5 is also tracked on its own (`FOCUS_LINES`: its own readiness rows, section and console entry `sog over 1.5`, with +100 to +129 split into +100 to +109, +110 to +119 and +120 to +129, `FOCUS_BANDS`). A season 2025-26 backtest of the same Over 1.5 bands at archived prices: `backend/nhl/scripts/research_nhl_sog_over_1_5_historical_bands.py` (output `artifacts/analysis/nhl/price_view/historical_2025_over_1_5/`). Data under `artifacts/analysis/nhl/price_view/weekly_<date>/`. The weekly evaluation schedule runs it after the weekly report (`price_view` in `backend/nhl/config/nhl_model_evaluation_schedule_v1.json`). The original one-off view (`--baseline/--export`) is unchanged. NHL Backlog P2.43.
- NHL scheduled daily runs (2026-11-03, NHL Backlog P2.33): morning prep 04:30 (05:30 until 2026-11-06; Mac wake 04:28 via `pmset`); `backend/nhl/scripts/run_nhl_scheduled_daily.py` (`com.proppadia.nhl.scheduled-daily`) at 05:45, 08:30, 11:30 local runs `daily --with-odds`, the cross-market capture and the 8rain export; results in `artifacts/operational/nhl/scheduled_daily/`. The 15-minute cross-market job runs under `caffeinate -i` (2026-11-10). Install/rollback: `bin/nhl_install_schedule.sh [--rollback]`. Contract: Comprehensive Daily Capture Contract (Scheduled daily runs).
- NHL 8rain paper-bet report: `backend/nhl/scripts/report_nhl_8rain_bets.py [--downloads ~/Downloads]` reads the operator's daily 8rain downloads (`8rainstation_daily_*.csv`, read-only; repeated wager IDs counted once) and writes the NHL record by market, side, line, model fair odds, EV at the price taken, plus-money prices, book, closing-line value, and price taken vs the price before the prediction (from the weekly plus-money price view). It is the operator's own betting record, so it is written only to the git-ignored `artifacts/analysis/nhl/8rain_bets/` (`report.md`, `bets.csv`, `summary.json`). NHL Backlog P2.43.
- NHL October 2026 month-end evaluation (published vs updated models): `backend/nhl/scripts/evaluate_nhl_month_end_updated_models.py` writes `docs/nhl/month_end_model_evaluation_2026-10.md`, the weekly evaluation's tables for October's graded Points and Saves picks as published and as rescored by the models cut over on 2026-11-01 (retrospective; it does not touch the improvement log). Findings in NHL Backlog P2.39 and P2.41.
- NHL SOG shrunk-rate shadow (`NHL_SOG_SHRUNK_RATE_K180_V1`; RETIRED 2026-11-16 with the other formula-family SOG shadows and the cold-start observer, NHL Backlog P2.59; lanes close as `RETIRED`, history kept): formerly the non-blocking daily-run lane `sog_shrunk_rate_k180_shadow` in `backend/nhl/sog_shrunk_rate_shadow.py`; captures under `artifacts/operational/nhl/sog_shrunk_rate_shadows/`, graded in postgame learning (per capture and latest pregame per player-game), shown in the daily summary and weekly evaluation; pairs with production SOG. Recipe and evidence in NHL Backlog P2.32.
- NHL SOG production model (`NHL_SOG_COUNT_HGB_V2` from the 2026-11-15 slate, V1's recipe refit on corrected PP TOI, `frozen_2026-11-15/`, `freeze_nhl_sog_hgb_count_model.py --freeze-v2`, rollback to V1 `NHL_SOG_HGB_VERSION=V1`; HGB since 2026-10-25; formula rollback `NHL_SOG_SCORER=poisson_baseline`; formula now shadow `NHL_SOG_POISSON_FORMULA_V1`, lane `sog_poisson_formula_shadow`; see the capture contract's "Production SOG scorer" paragraph). Features in `backend/nhl/sog_hgb_features.py`, frozen by `backend/nhl/scripts/freeze_nhl_sog_hgb_count_model.py` to `artifacts/analysis/nhl/sog_hgb_count_model/frozen_2026-10-25/`; scorer `backend/nhl/sog_hgb_count_model.py` (its shadow lane `sog_count_hgb_shadow` runs only in rollback mode). Evidence and the route A override: NHL Backlog P2.33 and `docs/nhl/model_promotion_rules.md`.
- NHL odds books: regions `us`, `us2`, `us_ex` plus Pinnacle requested by name in a second per-event call (2026-11-02; `backend/nhl/odds_regions.py`, `daily_capture.py`); see the capture contract's "Odds observations" section and NHL Backlog P2.42.
- NHL Saves production scorer: `NHL_SAVES_SHOTS_X_SAVE_RATE_V1` (2026-11-01; expected shots against x shrunk goalie save rate, negative binomial, no calibration), selected by `PRODUCTION` in `backend/nhl/saves_production.py` with Phoenix V2 as the one-step rollback; see the capture contract's "Production Saves scorer" paragraph and NHL Backlog P2.41.
- NHL Points HGB production artifact: the goals + assists model refit on training frames rebuilt with the restored 2024-25 Utah games (from the 2026-11-16 slate, manual run 13:35 PT before every game, identity `2f0824cf…`, `production_2026-11-16_utah_2024/`, frames from `backend/nhl/scripts/rebuild_nhl_points_training_frames.py`, NHL Backlog P2.57, route B), selected by `CONTRACT_PATH` in `backend/nhl/scripts/score_nhl_points_hgb_shadow.py` with the corrected-PP refit (`c940ae2f…`, 2026-11-15, P2.53) as the one-step rollback; before that the 2026-11-01 goals + assists model (`8cda6061…`); earlier: the PP-corrected refit (`fb701c67…`); the OFFSET+DEFENSE refit (`37771281…`) was rolled back on 2026-11-01 before any scoring run used it. See the capture contract's "HGB Points" paragraphs and NHL Backlog P2.31 and P2.39.
- NHL player performance pulse: `backend/nhl/scripts/extend_nhl_player_performance_pulse.py --as-of-date YYYY-MM-DD` writes a cumulative revision under `artifacts/analysis/nhl/player_performance_pulse/2026-10-07_final/revisions/`; lanes sog, saves, points (Phoenix) and points_hgb (production HGB). It prints a one-line PASS/FAIL integrity verdict (lane status, invalid evidence, invalid model identities, hash mismatches, missing files); the revision files hold the detail. Run it weekly or after a model or feature change, not after every daily run. The weekly evaluation build creates the week's revision itself when it is missing and marks an older pulse as STALE (2026-11-08).
- `docs/NHL Backlog.md`: prioritized outstanding NHL access, source-integrity, and operational-validation work.
- NHL season naming and the production season allow-list (`AUTHORIZED_SEASONS` in `backend/nhl/game_phase.py`; rollover procedure) are in the comprehensive capture contract's opening section (NHL Backlog P2.25).
- `docs/NHL Comprehensive Daily Capture Contract V1.md`: authoritative daily execution order and readiness gates, including prior-day reconciliation certification, void (PPD/SUSP/CNCL) prior-day games and off-day certificates, grading on the first official count (later NHL stat corrections do not regrade), and how market attachments bind a book's player name to one slate player (`backend/nhl/config/market_name_bindings.json`).
- The comprehensive capture contract records the RESILIENT_PREGAME source resolver and the separate research-only prediction-evidence classification. P2.17 contains bounded October 14/17 certified-outcome grading, October 18 SOG corroboration without grading, source replays, exact denominators, unchanged legacy grade hashes, and unresolved historical input/publication proof limits. October 18 has since certified (`CERTIFIED_FINAL`, 2026-10-19 daily run). Research grades do not change governed reconciliation, legacy populations, promotion eligibility, or betting-edge claims; natural-run acceptance remains open.
- The comprehensive capture contract also records the NHL wake/network-responsiveness purpose, Points ladder validity, roster coverage/integrity semantics, and late-outcome research grading sequence. Root `AGENTS.md` owns sandbox DNS escalation; consult it before authorized network inspection.
- Roster failure diagnosis and natural-run acceptance criteria are recorded in the comprehensive capture contract's “Roster availability incident finding” section and NHL Backlog P2.15. Per-game roster coverage (P2.13) is implemented: a partial-coverage roster package (`VERIFIED_PARTIAL_CURRENT_SLATE_ROSTER`) lets Points, Saves and SOG predict games whose two teams both have clean roster evidence; see the comprehensive capture contract's "Per-game roster coverage" section.
- The October 18 natural daily run `nhldaily_20261018T183659295070Z_49d62ee8` verified the corrected reconciliation → schedule → current-slate roster → feature/prediction order. Its 100-row October 18 roster observation is complete, prestart, manifest-valid, and transaction-committed; Points, Saves, and SOG daily predictions passed identity/hash validation for both scheduled games. The 18:42 mainline poll retained a MIDDAY market capture, while all three prop observers were outside their FINAL_PREGAME windows and no FINAL_PREGAME cards were retained yet. See the comprehensive capture contract and backlog P2.15 for detailed evidence; P2.15's natural-run acceptance was met and closed 2026-11-07 (slates 11-05 to 11-07, including the 09:30 PT early slate). The separate 686-row roster refresh targets October 17 during prior-date history finalization; it is not a duplicate October 18 observation. SOG's 18:27 missing-roster status-label defect (P2.16) is fixed: SOG now reports `ROSTER_NOT_READY` like Points and Saves. Invalid roster evidence and uncertified prior-day history remain blocking.
- Per-game slate coverage, participation grading, and restatement V4 (2026-10-18/19) are in the comprehensive capture contract's “Per-game slate coverage and participation grading” section; grade readers use `backend/nhl/reconciliation_grades.py`; resilient cross-market restatements for packages sealed before per-game grading come from `backend/nhl/scripts/restate_nhl_resilient_cross_market.py`. Scheduled per-game closing player-prop odds (phase CLOSING) and their verification report are described in the capture contract's "Scheduled per-game closing odds" paragraph; the one-week 06:00 PT odds-only trial (phase EARLY_TRIAL, 2026-10-23 to 10-29, complete) follows it, with its findings in NHL Backlog P2.28 and the open daily-run timing recommendation in P2.33. Evidence and counts: NHL Backlog P2.20–P2.22. The frozen SOG and Points HGB win/loss baseline (season to date through 2026-10-20, by line, side and probability band) is `docs/nhl/2026_sog_points_hgb_wl_baseline_2026-10-21.md`. Its both-sides price view (ROI by price, including against-the-model underdogs; the all-candidate export's `--price-both-sides` flag) is `docs/nhl/2026_sog_points_hgb_price_view_2026-10-21.md`.
- `docs/NHL Prediction-Only Operational Contract V1.md`: Points/Saves immutable capture identity, game-level eligibility, and reconciliation binding contract.
- `docs/NHL_PROJECT_BOOTSTRAP.md`: NHL startup standard requiring the Project Doctrine from day one.
- `docs/NHL UX Contract.md`: canonical NHL v1 front-facing UX contract (research + board modes).
- `docs/NHL Smoke Testing.md`: runbooks for `make nhl-checks-*`.
- `docs/NHL Prediction Quality Baseline.md`: fixed-window NHL backtest report command and output contract.
- `docs/NHL OpenAPI Review.md`: NHL OpenAPI snapshot and drift process.
- `docs/NHL SOG Command Deck.md`: compact daily command deck for NHL SOG pipeline, candidate upload flow, and walk-forward policy refresh.

## Other

- `docs/Project Map.md`: broad project inventory notes.
- Local storage moved to the external drive (operator, 2026-11-20/21; the Mac's disk is limited). Copied with `rsync -a`, checked with `diff -rq`, then deleted locally; restore by copying back with rsync (macOS rsync has no `--info=progress2`). Under `/Volumes/ACASIS 1/`:
  - `proppadia_mlb_external_backup_v1/statcast/raw/`: raw Statcast 2018-2026 (3.97 GB). Only needed to rebuild the normalized MLB platform; the daily refresh is planned as an append of the previous day only.
  - `proppadia_repo_archive/models_out/archive/` (27 GB, the MLB trainer's timestamped copies of every trained model, Feb-Jul 2026; the trainer recreates `models_out/archive` on its next run) and `proppadia_repo_archive/models_out/latest.prev.20260218T234939Z/` (the Feb 2026 model backup). Live models stay in `models_out/latest`.
  - `proppadia_repo_archive/venv/`: the old November 2025 Python environment (the repo runs `.venv`).
  - `proppadia_repo_archive/artifacts/analysis/model_development/mlb_ubo5_total_bases_15_live_platform_certification/`: the decommissioned UBO5 / TB1.5 certification outputs.
  - `proppadia_repo_archive/tmp/`: the 365 scratch items untouched since before 2026-11-01 (list in `tmp/move_to_drive_list.txt`).
  - Kept local on purpose while MLB models are still being evaluated and rebuilt (operator, 2026-11-21): they are rebuild inputs; move them to the drive once model building settles: `backend/mlb/data/external/retrosheet/` (11 GB), `backend/mlb/data/external/statsapi/raw/` (1.8 GB), `artifacts/ops/mlb_public_game_moneyline_sources/` and `_history_schedules/` (10 GB, the paused MLB moneyline daily lane).
- `docs/MLB Cutover Checklist.md`: final checklist to restore MLB site functionality.
- `docs/Prediction UX Unification Draft.md`: draft plan to unify MLB/NHL prediction UX into a shared research workspace model.
- `docs/Frontend Bundle Optimization Plan.md`: cautious phased frontend bundle-size reduction plan with nav stability guardrails and follow-up nav backlog.
- `docs/Cross-Sport Product Plan.md`: canonical cross-sport product rules, phases, acceptance criteria, and route/deprecation map.
- `docs/Cross-Sport Implementation Checklist.md`: file-level execution checklist for cross-sport UX and contract unification.
- `docs/Cross-Sport Sprint Schedule.md`: 4-week sprint sequence with commit boundaries and gate checks.
