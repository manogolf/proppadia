# Where to look

A map of where things live and where the pipelines leave their files, so folders can stay
collapsed. Code layout and services are in [`docs/Project Map.md`](<../docs/Project Map.md>); this page is about finding
files. Times are the Mac's clock (Pacific). Folders named `key=value` (`slate_date=`, `run_id=`,
`season=`) are partitions: open the newest one. Paths are from the repo root. Each path is a link (open the
preview, or Cmd+click in the editor); a path with a placeholder such as `<today>` links to the
deepest folder that exists.

When a new folder starts being written, add it here (operator 2026-11-23).

## The files you open most

| Want | Open | Written |
|---|---|---|
| NHL input watch (role changes, ice time jumps, gaps, hot streaks, goalies, lineup news) | [`artifacts/operational/nhl/input_watch/slate_date=<today>/run_id=<newest>/input_watch.md`](<../artifacts/operational/nhl/input_watch/>) | each NHL scheduled run; re-rendered 14:30 |
| The NHL CSV uploaded to 8rain | [`artifacts/operational/nhl/8rain_uploads/<today>/nhl_8rain_raw_manual_upload_*.csv`](<../artifacts/operational/nhl/8rain_uploads/>) (newest) | each NHL scheduled run |
| Did the station upload work? | `8rain_uploads/<today>/station_uploads.jsonl` (one line per dry run or upload; `outcome` `published`) and `station_upload_warning` in the run's `summary.json` | each NHL scheduled run |
| Novig paper-maker orders | [`artifacts/operational/nhl/novig/paper_maker/season=2026/slate_date=<d>/orders.csv`](<../artifacts/operational/nhl/novig/paper_maker/season=2026/>) | 05:45, 08:30, 11:30, 14:30 (games 1-6h out) |
| Novig paper-maker results | same folder, `graded.csv`; season totals [`artifacts/operational/nhl/novig/paper_maker/summary.csv`](<../artifacts/operational/nhl/novig/paper_maker/summary.csv>) | next morning, once Novig publishes the trade file |
| Your station dailies and NHL season record | [`artifacts/analysis/nhl/8rain_bets/daily/`](<../artifacts/analysis/nhl/8rain_bets/daily/>), [`artifacts/analysis/nhl/8rain_bets/report.md`](<../artifacts/analysis/nhl/8rain_bets/report.md>) | when a daily is reviewed |
| NHL weekly model evaluation | [`docs/nhl/weekly_model_evaluation_<Saturday>.md`](<../docs/nhl/>) | Sundays |
| NHL plus-money price view | [`docs/nhl/plus_money_price_view.md`](<../docs/nhl/plus_money_price_view.md>) | Sundays |
| Did an NHL scheduled run work? | [`artifacts/operational/nhl/scheduled_daily/<today>/<run>/summary.json`](<../artifacts/operational/nhl/scheduled_daily/>), one `.log` per step | 05:45, 08:30, 11:30 |
| Today's NHL predictions | [`backend/nhl/data/processed/daily_runs/<run_id>/`](<../backend/nhl/data/processed/daily_runs/>) (`points_predictions.csv`, `saves_predictions.csv`, [`sog_predictions_*.csv`](<../backend/nhl/data/processed/daily_runs/>)) | each NHL scheduled run |
| Open work, decisions and findings | [`docs/NHL Backlog.md`](<../docs/NHL Backlog.md>), [`docs/MLB Post-Phase-6 Backlog.md`](<../docs/MLB Post-Phase-6 Backlog.md>) | as work is done |
| MLB strikeout blend ledgers (off-season paper tracking) | [`backend/mlb/data/research/strikeout_blend_shadow/v1/`](<../backend/mlb/data/research/strikeout_blend_shadow/v1/>) | when the scorer runs |
| MLB daily landing page (in season) | [`artifacts/analysis/mlb/daily/<date>/INDEX.md`](<../artifacts/analysis/mlb/daily/>) (last 2026-10-29) | MLB daily runs |

## Top-level folders

| Folder | What it holds | Status |
|---|---|---|
| [`backend/`](<../backend/>) | All pipeline and API code ([`nhl/`](<../backend/nhl/>), [`mlb/`](<../backend/mlb/>), [`app/`](<../backend/app/>), [`domains/`](<../backend/domains/>), [`scripts/`](<../backend/scripts/>), [`shared/`](<../backend/shared/>), [`supabase/`](<../backend/supabase/>), [`tests/`](<../backend/tests/>)) | current |
| [`frontend/`](<../frontend/>) | Web app (Vite) | current |
| [`docs/`](<../docs/>) | Contracts, backlogs, runbooks, reports (index: [`docs/README.md`](<../docs/README.md>)) | current |
| [`artifacts/`](<../artifacts/>) | Pipeline output and research results (below) | current |
| [`bin/`](<../bin/>) | Shell entry points: `./bin/python`, schedule installers, MLB hooks | current |
| [`tmp/`](<../tmp/>) | Scratch work (git-ignored except a few files); safe to ignore | scratch |
| [`vendor/`](<../vendor/>) | Pinned Python wheels and lock file for rebuilding `.venv` | current |
| [`models_out/`](<../models_out/>) | Model files: [`latest/`](<../models_out/latest/>) (MLB `.joblib` models, [`MODEL_INDEX.json`](<../models_out/latest/MODEL_INDEX.json>)), [`nhl/`](<../models_out/nhl/>) (older NHL SOG models) | git-ignored |
| [`archive/`](<../archive/>) | Retired frontend, old workflows, cleanup backups | history |
| [`backups/`](<../backups/>) | Old NHL database dumps | history |
| [`exports/`](<../exports/>) | Old training CSVs (last written 2025-11) | history, git-ignored |
| [`logs/`](<../logs/>) | [`nhl_daily_STATUS.txt`](<../logs/nhl_daily_STATUS.txt>), last written 2026-04-16 | history, git-ignored |
| [`nhl daily run logs/`](<../nhl daily run logs/>) | NHL daily logs to 2026-02 | history |
| [`nhl/`](<../nhl/>) | Old NHL notes and static site | history |
| [`mlb/`](<../mlb/>) | Old MLB ML folder | history |

## `docs/`

- Top level: contracts, runbooks and backlogs by name (`NHL ...`, `MLB ...`). Start from [`docs/README.md`](<../docs/README.md>).
- [`docs/nhl/`](<../docs/nhl/>): NHL reports: weekly evaluations, month-end reviews, price view, promotion rules, data-integrity write-ups.
- [`docs/contracts/`](<../docs/contracts/>): MLB 2026 contracts, one folder each.
- [`docs/operations/`](<../docs/operations/>): database access and deployment receipts.
- [`docs/baseball/`](<../docs/baseball/>), [`docs/engineering/`](<../docs/engineering/>), [`docs/model_development/`](<../docs/model_development/>), [`docs/openapi/`](<../docs/openapi/>): one or two reference files each.

## `artifacts/`

| Folder | What it holds |
|---|---|
| [`operational/nhl/`](<../artifacts/operational/nhl/>) | Everything the NHL daily pipeline writes (section below) |
| [`operational/mlb/`](<../artifacts/operational/mlb/>) | MLB one-off operational records (season close, deployments, canaries) |
| [`analysis/nhl/`](<../artifacts/analysis/nhl/>) | NHL research, one folder per study (section below) |
| [`analysis/mlb/`](<../artifacts/analysis/mlb/>) | MLB research and daily output; it has its own map: [`artifacts/analysis/mlb/README.md`](<../artifacts/analysis/mlb/README.md>) |
| [`analysis/`](<../artifacts/analysis/>) (others) | [`automation_audit/`](<../artifacts/analysis/automation_audit/>), [`network_monitor/`](<../artifacts/analysis/network_monitor/>), [`repository_hygiene/`](<../artifacts/analysis/repository_hygiene/>), [`storage_audit/`](<../artifacts/analysis/storage_audit/>), small [`nba/`](<../artifacts/analysis/nba/>), [`wta/`](<../artifacts/analysis/wta/>) studies |
| [`ops/`](<../artifacts/ops/>) | MLB job logs and locks, mostly from the 2026 season (BvP, market captures) |
| [`season_baselines/`](<../artifacts/season_baselines/>) | Day-0 baselines for MLB and NHL quality checks |
| [`releases/`](<../artifacts/releases/>), [`mlb_models_bundle/`](<../artifacts/mlb_models_bundle/>) | MLB model release records and bundles |
| [`activation/`](<../artifacts/activation/>) | Database promotion and access activation records |
| [`raw/mlb/`](<../artifacts/raw/mlb/>) | MLB feature spine source data |
| `raw/nhl/moneypuck/<date>/` | MoneyPuck game-by-game lines, skaters, team games and shots, 2023-24 on (research only; non-commercial terms). Moved to `/Volumes/ACASIS 1/proppadia_nhl_external_backup_v1/moneypuck/` on 2026-11-24; copy back to rerun (`docs/README.md`) |
| [`archive/`](<../artifacts/archive/>), [`archive_index/`](<../artifacts/archive_index/>), [`quarantine/`](<../artifacts/quarantine/>) | Moved-aside output and its index |
| top-level `*.jsonl`, `*.csv` | Running histories (MLB pipeline, season activation, cutover, NHL SOG calibration) |

## What runs on the Mac

| When | Job | Writes to |
|---|---|---|
| 04:30 | NHL morning prep (`com.proppadia.nhl.morning-orchestration`) | [`artifacts/operational/nhl/morning/<date>/`](<../artifacts/operational/nhl/morning/>) |
| 05:45, 08:30, 11:30 | NHL scheduled daily run (`com.proppadia.nhl.scheduled-daily`) | [`artifacts/operational/nhl/`](<../artifacts/operational/nhl/>) (most folders) |
| every 15 min | NHL cross-market capture (`com.proppadia.nhl.mainline-cross-market-shadow`) | [`cross_market_shadow/`](<../artifacts/operational/nhl/cross_market_shadow/>), [`odds_observations/`](<../artifacts/operational/nhl/odds_observations/>) |
| every minute (captures near puck drop) | NHL closing prop odds (`com.proppadia.nhl.closing-prop-odds`) | [`odds_observations/`](<../artifacts/operational/nhl/odds_observations/>) |
| 14:30 | NHL late lineup watch (`com.proppadia.nhl.late-lineup-watch`) | [`projected_lineups/`](<../artifacts/operational/nhl/projected_lineups/>), [`input_watch/`](<../artifacts/operational/nhl/input_watch/>), [`novig/`](<../artifacts/operational/nhl/novig/>) |
| ~21:00 | NHL postgame learning (grades the slate) | [`postgame_reconciliation/`](<../artifacts/operational/nhl/postgame_reconciliation/>), shadow grades |
| 06:15 (off-season) | MLB roster refresh (`com.proppadia.mlb.offseason-roster-refresh`) | database |

The MLB in-season jobs are not loaded during the off-season. Their logs from 2026 are in [`artifacts/ops/`](<../artifacts/ops/>).

## NHL: `artifacts/operational/nhl/`

**Run records**
- [`daily_runs/run_id=<id>/`](<../artifacts/operational/nhl/daily_runs/>): receipt per daily run (`parent_receipt.json`, `RUN_COMPLETE.json`). Names start `nhldaily_YYYYMMDD`, so they sort by date.
- [`scheduled_daily/<date>/<run>/`](<../artifacts/operational/nhl/scheduled_daily/>): a log per step and `summary.json`; [`launchagent.*.log`](<../artifacts/operational/nhl/>) and [`late_lineup_watch.stdout.log`](<../artifacts/operational/nhl/scheduled_daily/late_lineup_watch.stdout.log>) at the top.
- [`morning/<date>/`](<../artifacts/operational/nhl/morning/>), [`sentinels/<date>/`](<../artifacts/operational/nhl/sentinels/>) (run-health checks), [`slates/<date>/`](<../artifacts/operational/nhl/slates/>) (schedule as fetched, `slate_health.json`).

**What you read**
- [`input_watch/slate_date=<d>/run_id=<id>/`](<../artifacts/operational/nhl/input_watch/>): `input_watch.md` (read this), `input_watch.json`.
- [`8rain_uploads/<date>/`](<../artifacts/operational/nhl/8rain_uploads/>): the 8rain CSV and its lineage file, one pair per run.
- [`8rain_catalog/retrieval=<time>/`](<../artifacts/operational/nhl/8rain_catalog/>): 8rain's player catalog, used to map names.
- [`novig/`](<../artifacts/operational/nhl/novig/>): `season=2026/slate_date=<d>/observation=<time>/` (books per capture), `trades/date=<d>/` (Novig's daily trade file), [`market_history/`](<../artifacts/operational/nhl/novig/market_history/>) (settled markets), [`paper_maker/`](<../artifacts/operational/nhl/novig/paper_maker/>) (the paper-maker ledger).

**Inputs captured each day**
- [`odds_observations/season=2026/slate_date=<d>/`](<../artifacts/operational/nhl/odds_observations/season=2026/>): odds from every book; source for prices and closing lines.
- [`cross_market_shadow/`](<../artifacts/operational/nhl/cross_market_shadow/>): the 15-minute capture and its grades.
- [`projected_lineups/`](<../artifacts/operational/nhl/projected_lineups/>): NHL.com lineups and status reports ([`season=2026/`](<../artifacts/operational/nhl/projected_lineups/season=2026/>)), Daily Faceoff ([`dailyfaceoff/`](<../artifacts/operational/nhl/projected_lineups/dailyfaceoff/>)).
- [`roster_observations/`](<../artifacts/operational/nhl/roster_observations/>), [`sog_feature_inputs/`](<../artifacts/operational/nhl/sog_feature_inputs/>), [`points_feature_evidence/`](<../artifacts/operational/nhl/points_feature_evidence/>): model inputs as captured.
- [`points_market_attachments/`](<../artifacts/operational/nhl/points_market_attachments/>), [`sog_market_attachments/`](<../artifacts/operational/nhl/sog_market_attachments/>), [`saves_market_attachments/`](<../artifacts/operational/nhl/saves_market_attachments/>): market line matched to each prediction.
- [`points_prediction_only/`](<../artifacts/operational/nhl/points_prediction_only/>), [`saves_prediction_only/`](<../artifacts/operational/nhl/saves_prediction_only/>), [`sog_prediction_only/`](<../artifacts/operational/nhl/sog_prediction_only/>): prediction-only records.
- [`shot_attempts_source_diagnostics/`](<../artifacts/operational/nhl/shot_attempts_source_diagnostics/>), [`pp_toi_source_conflicts/`](<../artifacts/operational/nhl/pp_toi_source_conflicts/>): data-source checks per run.

**Grading**
- [`postgame_reconciliation/<date>/`](<../artifacts/operational/nhl/postgame_reconciliation/>), plus [`request_runs/`](<../artifacts/operational/nhl/postgame_reconciliation/request_runs/>), [`acquisition_receipts/`](<../artifacts/operational/nhl/postgame_reconciliation/acquisition_receipts/>), [`learning_restatements/`](<../artifacts/operational/nhl/postgame_reconciliation/learning_restatements/>), [`status_evidence/`](<../artifacts/operational/nhl/postgame_reconciliation/status_evidence/>).

**Shadows still writing** (graded, not used for picks)
- [`points_role_shadow/`](<../artifacts/operational/nhl/points_role_shadow/>), [`saves_m2_shadow/`](<../artifacts/operational/nhl/saves_m2_shadow/>), [`points_candidate_shadows/`](<../artifacts/operational/nhl/points_candidate_shadows/>), [`sog_candidate_shadows/`](<../artifacts/operational/nhl/sog_candidate_shadows/>), [`points_hgb_shadow/`](<../artifacts/operational/nhl/points_hgb_shadow/>), [`sog_fixed_blend_prospective/`](<../artifacts/operational/nhl/sog_fixed_blend_prospective/>).

**Stopped writing** (history kept; last write 2026-11-16 or 11-17)
- [`sog_formula_shadows/`](<../artifacts/operational/nhl/sog_formula_shadows/>), [`sog_shrunk_rate_shadows/`](<../artifacts/operational/nhl/sog_shrunk_rate_shadows/>), [`sog_fixed_blend_shadows/`](<../artifacts/operational/nhl/sog_fixed_blend_shadows/>), [`sog_fixed_blend_grades/`](<../artifacts/operational/nhl/sog_fixed_blend_grades/>), [`sog_divergence_shadows/`](<../artifacts/operational/nhl/sog_divergence_shadows/>), [`sog_structural_correction_shadows/`](<../artifacts/operational/nhl/sog_structural_correction_shadows/>), [`points_per_minute_shadows/`](<../artifacts/operational/nhl/points_per_minute_shadows/>).

**One-off or preseason** (not written by daily runs)
- [`8rain_test/`](<../artifacts/operational/nhl/8rain_test/>), [`historical_market_and_sog_recovery_v1/`](<../artifacts/operational/nhl/historical_market_and_sog_recovery_v1/>), [`market_diagnostics/`](<../artifacts/operational/nhl/market_diagnostics/>), [`moneyline_team_history/`](<../artifacts/operational/nhl/moneyline_team_history/>), [`points_model_authority/`](<../artifacts/operational/nhl/points_model_authority/>), [`pp_toi_recovery_execution/`](<../artifacts/operational/nhl/pp_toi_recovery_execution/>), [`preseason_catchup/`](<../artifacts/operational/nhl/preseason_catchup/>), [`preseason_event_props/`](<../artifacts/operational/nhl/preseason_event_props/>), [`shot_attempts_recovery/`](<../artifacts/operational/nhl/shot_attempts_recovery/>), [`shot_attempts_recovery_execution/`](<../artifacts/operational/nhl/shot_attempts_recovery_execution/>), [`sog_market_coverage_reconstructions/`](<../artifacts/operational/nhl/sog_market_coverage_reconstructions/>), [`sog_toi_repair/`](<../artifacts/operational/nhl/sog_toi_repair/>).

## NHL: other places

- [`artifacts/analysis/nhl/`](<../artifacts/analysis/nhl/>): one folder per study, most dated; findings are in [`docs/NHL Backlog.md`](<../docs/NHL Backlog.md>). Still updated: [`8rain_bets/`](<../artifacts/analysis/nhl/8rain_bets/>), [`price_view/weekly_<date>/`](<../artifacts/analysis/nhl/price_view/>), [`model_evaluation/`](<../artifacts/analysis/nhl/model_evaluation/>), [`novig_paper_maker/<date>/`](<../artifacts/analysis/nhl/novig_paper_maker/>).
- [`backend/nhl/data/processed/`](<../backend/nhl/data/processed/>): predictions per run ([`daily_runs/<run_id>/`](<../backend/nhl/data/processed/daily_runs/>)) and training tables.
- [`backend/nhl/exports/`](<../backend/nhl/exports/>): odds history and attachment integrity by date ([`odds_history/<date>/`](<../backend/nhl/exports/odds_history/>)), training exports.
- [`backend/nhl/config/`](<../backend/nhl/config/>): schedules and switches (for example the weekly evaluation schedule).

## MLB: other places

- [`artifacts/analysis/mlb/README.md`](<../artifacts/analysis/mlb/README.md>): MLB's own artifact map (daily landing pages, review aids, model quality).
- [`backend/mlb/data/`](<../backend/mlb/data/>): [`external/`](<../backend/mlb/data/external/>) (normalized Retrosheet tables, historical prop odds), [`research/`](<../backend/mlb/data/research/>) (strikeout blend ledgers, DH validation), [`processed/`](<../backend/mlb/data/processed/>), [`raw/`](<../backend/mlb/data/raw/>), [`runtime/`](<../backend/mlb/data/runtime/>).
- [`docs/MLB Post-Phase-6 Backlog.md`](<../docs/MLB Post-Phase-6 Backlog.md>): open MLB work, including off-season model building.
