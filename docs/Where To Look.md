# Where to look

A map of where things live and where the pipelines leave their files, so folders can stay
collapsed. Code layout and services are in `docs/Project Map.md`; this page is about finding
files. Times are the Mac's clock (Pacific). Folders named `key=value` (`slate_date=`, `run_id=`,
`season=`) are partitions: open the newest one. Paths are from the repo root.

When a new folder starts being written, add it here (operator 2026-11-23).

## The files you open most

| Want | Open | Written |
|---|---|---|
| NHL input watch (role changes, gaps, hot streaks, goalies, lineup news) | `artifacts/operational/nhl/input_watch/slate_date=<today>/run_id=<newest>/input_watch.md` | each NHL scheduled run; re-rendered 14:30 |
| The NHL CSV uploaded to 8rain | `artifacts/operational/nhl/8rain_uploads/<today>/nhl_8rain_raw_manual_upload_*.csv` (newest) | each NHL scheduled run |
| Novig paper-maker orders | `artifacts/operational/nhl/novig/paper_maker/season=2026/slate_date=<d>/orders.csv` | 05:45, 08:30, 11:30, 14:30 (games 1-6h out) |
| Novig paper-maker results | same folder, `graded.csv`; season totals `artifacts/operational/nhl/novig/paper_maker/summary.csv` | next morning, once Novig publishes the trade file |
| Your station dailies and NHL season record | `artifacts/analysis/nhl/8rain_bets/daily/`, `artifacts/analysis/nhl/8rain_bets/report.md` | when a daily is reviewed |
| NHL weekly model evaluation | `docs/nhl/weekly_model_evaluation_<Saturday>.md` | Sundays |
| NHL plus-money price view | `docs/nhl/plus_money_price_view.md` | Sundays |
| Did an NHL scheduled run work? | `artifacts/operational/nhl/scheduled_daily/<today>/<run>/summary.json`, one `.log` per step | 05:45, 08:30, 11:30 |
| Today's NHL predictions | `backend/nhl/data/processed/daily_runs/<run_id>/` (`points_predictions.csv`, `saves_predictions.csv`, `sog_predictions_*.csv`) | each NHL scheduled run |
| Open work, decisions and findings | `docs/NHL Backlog.md`, `docs/MLB Post-Phase-6 Backlog.md` | as work is done |
| MLB strikeout blend ledgers (off-season paper tracking) | `backend/mlb/data/research/strikeout_blend_shadow/v1/` | when the scorer runs |
| MLB daily landing page (in season) | `artifacts/analysis/mlb/daily/<date>/INDEX.md` (last 2026-10-29) | MLB daily runs |

## Top-level folders

| Folder | What it holds | Status |
|---|---|---|
| `backend/` | All pipeline and API code (`nhl/`, `mlb/`, `app/`, `domains/`, `scripts/`, `shared/`, `supabase/`, `tests/`) | current |
| `frontend/` | Web app (Vite) | current |
| `docs/` | Contracts, backlogs, runbooks, reports (index: `docs/README.md`) | current |
| `artifacts/` | Pipeline output and research results (below) | current |
| `bin/` | Shell entry points: `./bin/python`, schedule installers, MLB hooks | current |
| `tmp/` | Scratch work (git-ignored except a few files); safe to ignore | scratch |
| `vendor/` | Pinned Python wheels and lock file for rebuilding `.venv` | current |
| `models_out/` | Model files: `latest/` (MLB `.joblib` models, `MODEL_INDEX.json`), `nhl/` (older NHL SOG models) | git-ignored |
| `archive/` | Retired frontend, old workflows, cleanup backups | history |
| `backups/` | Old NHL database dumps | history |
| `exports/` | Old training CSVs (last written 2025-11) | history, git-ignored |
| `logs/` | `nhl_daily_STATUS.txt`, last written 2026-04-16 | history, git-ignored |
| `nhl daily run logs/` | NHL daily logs to 2026-02 | history |
| `nhl/` | Old NHL notes and static site | history |
| `mlb/` | Old MLB ML folder | history |

## `docs/`

- Top level: contracts, runbooks and backlogs by name (`NHL ...`, `MLB ...`). Start from `docs/README.md`.
- `docs/nhl/`: NHL reports: weekly evaluations, month-end reviews, price view, promotion rules, data-integrity write-ups.
- `docs/contracts/`: MLB 2026 contracts, one folder each.
- `docs/operations/`: database access and deployment receipts.
- `docs/baseball/`, `docs/engineering/`, `docs/model_development/`, `docs/openapi/`: one or two reference files each.

## `artifacts/`

| Folder | What it holds |
|---|---|
| `operational/nhl/` | Everything the NHL daily pipeline writes (section below) |
| `operational/mlb/` | MLB one-off operational records (season close, deployments, canaries) |
| `analysis/nhl/` | NHL research, one folder per study (section below) |
| `analysis/mlb/` | MLB research and daily output; it has its own map: `artifacts/analysis/mlb/README.md` |
| `analysis/` (others) | `automation_audit/`, `network_monitor/`, `repository_hygiene/`, `storage_audit/`, small `nba/`, `wta/` studies |
| `ops/` | MLB job logs and locks, mostly from the 2026 season (BvP, market captures) |
| `season_baselines/` | Day-0 baselines for MLB and NHL quality checks |
| `releases/`, `mlb_models_bundle/` | MLB model release records and bundles |
| `activation/` | Database promotion and access activation records |
| `raw/mlb/` | MLB feature spine source data |
| `archive/`, `archive_index/`, `quarantine/` | Moved-aside output and its index |
| top-level `*.jsonl`, `*.csv` | Running histories (MLB pipeline, season activation, cutover, NHL SOG calibration) |

## What runs on the Mac

| When | Job | Writes to |
|---|---|---|
| 04:30 | NHL morning prep (`com.proppadia.nhl.morning-orchestration`) | `artifacts/operational/nhl/morning/<date>/` |
| 05:45, 08:30, 11:30 | NHL scheduled daily run (`com.proppadia.nhl.scheduled-daily`) | `artifacts/operational/nhl/` (most folders) |
| every 15 min | NHL cross-market capture (`com.proppadia.nhl.mainline-cross-market-shadow`) | `cross_market_shadow/`, `odds_observations/` |
| every minute (captures near puck drop) | NHL closing prop odds (`com.proppadia.nhl.closing-prop-odds`) | `odds_observations/` |
| 14:30 | NHL late lineup watch (`com.proppadia.nhl.late-lineup-watch`) | `projected_lineups/`, `input_watch/`, `novig/` |
| ~21:00 | NHL postgame learning (grades the slate) | `postgame_reconciliation/`, shadow grades |
| 06:15 (off-season) | MLB roster refresh (`com.proppadia.mlb.offseason-roster-refresh`) | database |

The MLB in-season jobs are not loaded during the off-season. Their logs from 2026 are in `artifacts/ops/`.

## NHL: `artifacts/operational/nhl/`

**Run records**
- `daily_runs/run_id=<id>/`: receipt per daily run (`parent_receipt.json`, `RUN_COMPLETE.json`). Names start `nhldaily_YYYYMMDD`, so they sort by date.
- `scheduled_daily/<date>/<run>/`: a log per step and `summary.json`; `launchagent.*.log` and `late_lineup_watch.stdout.log` at the top.
- `morning/<date>/`, `sentinels/<date>/` (run-health checks), `slates/<date>/` (schedule as fetched, `slate_health.json`).

**What you read**
- `input_watch/slate_date=<d>/run_id=<id>/`: `input_watch.md` (read this), `input_watch.json`.
- `8rain_uploads/<date>/`: the 8rain CSV and its lineage file, one pair per run.
- `8rain_catalog/retrieval=<time>/`: 8rain's player catalog, used to map names.
- `novig/`: `season=2026/slate_date=<d>/observation=<time>/` (books per capture), `trades/date=<d>/` (Novig's daily trade file), `market_history/` (settled markets), `paper_maker/` (the paper-maker ledger).

**Inputs captured each day**
- `odds_observations/season=2026/slate_date=<d>/`: odds from every book; source for prices and closing lines.
- `cross_market_shadow/`: the 15-minute capture and its grades.
- `projected_lineups/`: NHL.com lineups and status reports (`season=2026/`), Daily Faceoff (`dailyfaceoff/`).
- `roster_observations/`, `sog_feature_inputs/`, `points_feature_evidence/`: model inputs as captured.
- `points_market_attachments/`, `sog_market_attachments/`, `saves_market_attachments/`: market line matched to each prediction.
- `points_prediction_only/`, `saves_prediction_only/`, `sog_prediction_only/`: prediction-only records.
- `shot_attempts_source_diagnostics/`, `pp_toi_source_conflicts/`: data-source checks per run.

**Grading**
- `postgame_reconciliation/<date>/`, plus `request_runs/`, `acquisition_receipts/`, `learning_restatements/`, `status_evidence/`.

**Shadows still writing** (graded, not used for picks)
- `points_role_shadow/`, `saves_m2_shadow/`, `points_candidate_shadows/`, `sog_candidate_shadows/`, `points_hgb_shadow/`, `sog_fixed_blend_prospective/`.

**Stopped writing** (history kept; last write 2026-11-16 or 11-17)
- `sog_formula_shadows/`, `sog_shrunk_rate_shadows/`, `sog_fixed_blend_shadows/`, `sog_fixed_blend_grades/`, `sog_divergence_shadows/`, `sog_structural_correction_shadows/`, `points_per_minute_shadows/`.

**One-off or preseason** (not written by daily runs)
- `8rain_test/`, `historical_market_and_sog_recovery_v1/`, `market_diagnostics/`, `moneyline_team_history/`, `points_model_authority/`, `pp_toi_recovery_execution/`, `preseason_catchup/`, `preseason_event_props/`, `shot_attempts_recovery/`, `shot_attempts_recovery_execution/`, `sog_market_coverage_reconstructions/`, `sog_toi_repair/`.

## NHL: other places

- `artifacts/analysis/nhl/`: one folder per study, most dated; findings are in `docs/NHL Backlog.md`. Still updated: `8rain_bets/`, `price_view/weekly_<date>/`, `model_evaluation/`, `novig_paper_maker/<date>/`.
- `backend/nhl/data/processed/`: predictions per run (`daily_runs/<run_id>/`) and training tables.
- `backend/nhl/exports/`: odds history and attachment integrity by date (`odds_history/<date>/`), training exports.
- `backend/nhl/config/`: schedules and switches (for example the weekly evaluation schedule).

## MLB: other places

- `artifacts/analysis/mlb/README.md`: MLB's own artifact map (daily landing pages, review aids, model quality).
- `backend/mlb/data/`: `external/` (normalized Retrosheet tables, historical prop odds), `research/` (strikeout blend ledgers, DH validation), `processed/`, `raw/`, `runtime/`.
- `docs/MLB Post-Phase-6 Backlog.md`: open MLB work, including off-season model building.
