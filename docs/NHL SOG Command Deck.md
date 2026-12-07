# NHL SOG Command Deck

Purpose: replace scattered notepad commands with one stable reference for the NHL SOG workflow.

Quick index tool:

```bash
bin/nhl_ops.sh list
bin/nhl_ops.sh show daily
bin/nhl_ops.sh show candidates
bin/nhl_ops.sh show bakeoff-trigger
bin/nhl_ops.sh copy candidates
bin/nhl_ops.sh export tmp/nhl_ops_commands.txt
```

## Legacy SOG Grading / Book-Upload Runbook (Quick 1-9)

This is the established SOG grading/book workflow, separate from the current
8rain operational sequence above. Its candidate settings are policies, not
global prediction or 8rain schema limits.

- `Step 1`: Load env vars.
- `Step 2`: Run NHL daily pipeline.
- `Step 3`: Build the legacy full-slate SOG book-upload CSV.
- `Step 3b` (optional): Trigger full bakeoff only on large slates (`>=8` games).
- `Step 4`: Build candidate upload CSV (choose one):
  - `4a` Default daily upload (recommended).
  - `4b` Conservative daily upload.
  - `4c` Executable-reconciled testing profile.
  - `4d` Recency + over-shrink shadow profile (no upload overwrite).
- `Step 5`: Upload candidate CSV to grading tool.
- `Step 6`: Download grader CSV after games are final.
- `Step 7`: Summarize graded results.
- `Step 8`: Run anchored reevaluation.
- `Step 9`: Run live truth gate.

Detailed commands for each step remain below.

## Current 8rain Operator Sequence

This is the current operational path; it is separate from the historical SOG
grading/book-upload workflow below. Since 2026-12-04 the scheduled runs also
upload the file to the station (P3 NHL) automatically; see below.

Since 2026-11-03 steps 1, 2 and 5 run automatically at 05:45, 08:30 and 11:30
local (`com.proppadia.nhl.scheduled-daily`, `run_nhl_scheduled_daily.py`; NHL
Backlog P2.33), and step 04 uploads the newest CSV in
`artifacts/operational/nhl/8rain_uploads/YYYY-MM-DD/` to the station's P3 NHL
model (`upload_nhl_8rain_station.py`, dry run first, strict; NHL Backlog
P2.117). After a manual export, upload with
`./bin/python backend/nhl/scripts/upload_nhl_8rain_station.py` (`--check` for a
dry run only). Each run's result is in
`artifacts/operational/nhl/scheduled_daily/YYYY-MM-DD/<run>/summary.json`.
The manual run is step 1, `./bin/python -m backend.nhl.cli daily --with-odds`
(`bin/nhl_ops.sh show daily`). Since 2026-12-06 a READY `--with-odds` run ends with steps 2
and 3 itself (cross-market capture, then the 8rain export; warn-only) and prints
`NHL_8RAIN_FILE=<csv>` and the upload command; it does not upload. The scheduled runner passes
`--no-8rain-file` and runs those steps, plus the station upload, on its own. The single steps
below still work at any other time.

1. Run today's normal pipeline and acquire fresh odds:

   ```bash
   ./bin/python -m backend.nhl.cli daily --with-odds
   ```

2. Run the current-slate mainline cross-market capture. Use `AUTO` for the
   first run; use `REFRESH` when refreshing an already captured slate:

   ```bash
   SLATE=$(TZ=America/New_York date +%F)
   ./bin/python backend/nhl/scripts/run_nhl_mainline_cross_market_capture_warn_only.py \
     --slate-date "$SLATE" --phase AUTO
   ```

   For a later same-slate refresh, change `--phase AUTO` to `--phase REFRESH`.
   AUTO is not blocked by time to puck drop or a noon-only window. Its resolved
   package phase is `MIDDAY` by default, or `FINAL_PREGAME` inside the existing
   20–75 minute band; the first-start time and minutes remaining are diagnostics.

3. Inspect the emitted status JSON. Continue only when today's canonical slate,
   current predictions, market observation, and immutable capture package are
   present and healthy.
4. Opening-season collection mode is `RAW_PREDICTION_COLLECTION`: send all
   valid, mappable reference-model predictions to 8rain while collecting
   several slates of evidence. EV, edge/gap, price, probability bands, line
   preferences, candidate counts, and one-per-player settings remain optional
   research policies and do not gate this default export.
5. Run the normal operator command. It resolves the newest valid successful
   MIDDAY, FINAL_PREGAME, or REFRESH package for today's New York date, reuses
   a validated current-day NHL catalog or fetches and retains one when absent,
   builds rich raw decision ledgers and mapping exceptions, then validates the combined
   thin CSV for today's slate:

   ```bash
   bin/nhl_ops.sh eight-rain-export --latest-refresh
   ```

   For reproducibility or a manual override, pass the exact immutable package
   directory with `--package`. The legacy SOG/Points/Saves selectors and policy
   files remain available for explicit filtered research.
6. Review the lineage report, then upload the immutable CSV under
  `artifacts/operational/nhl/8rain_uploads/YYYY-MM-DD/` with
  `upload_nhl_8rain_station.py` (scheduled runs do this as step 04). Its
  filename includes the ET export timestamp and cross-market state prefix. The
  export command itself never uploads externally.

## Morning Postgame Learning

The 2026 regular season began on September 29. NHL official `gameType` is the
phase authority (`1` preseason, `2` regular season, `3` postseason). A normal
morning `daily --with-odds` run now checks the prior New York calendar date
before it updates prior-day history. It reuses a complete hash-verified
reconciliation package or invokes the governed official-outcome reconciler
when no package exists. Non-final slates are recorded as `NOT_FINAL` and do
not receive invented outcomes.

The governed package supplies Moneyline and Puck Line reference grades. When
an immutable FINAL_PREGAME cross-market capture exists, the same morning flow
grades its mainline and any available challenger identities separately.
Challenger absence is nonfatal. SOG, Points, and Saves rows without sufficient
official identity/participation evidence remain explicitly unresolved; confirmed
Saves relief appearances remain outside the conditional starter denominator.
The prior-day statuses and row counts are retained in the daily parent receipt.

If an active regular-season prior slate has no immutable cross-market
FINAL_PREGAME capture, morning reconciliation still records verified official
outcomes and grades other source-backed lanes. Moneyline/Puck Line capture
grades are marked unavailable because no immutable source exists; no REFRESH
or later artifact is substituted. A direct reconciliation that requires the
active cross-market evaluation still enforces exactly one valid FINAL_PREGAME
capture, and duplicate captures remain blocking.

No separate morning `bin/nhl_postgame_reconcile.sh` or `grade-capture` step is
required. Intraday REFRESH snapshots remain append-only and retain their
observation IDs, timestamps, books, lines, prices, and capture identity. 8rain
is downstream export and upload tooling; it is not an outcome or grading
authority.

8rain importer acceptance note:

- `IMPORTER_ACCEPTANCE_DECIMAL = CONFIRMED` for decimal `WIN %` input.
- `IMPORTER_ACCEPTANCE_D_SUFFIX = CONFIRMED` for d-suffixed American `WIN %` input.
- Semantic equivalence on a current slate remains unverified. Keep the
  operational default unchanged until that check is completed.
- Even odds: 8rain displayed a plain `+100`/`-100` `WIN %` as fair -9900
  (2026-11-02, two SOG Over 1.5 rows at 49.97%). The default American
  representation now sends `+101`/`-101` for any probability that rounds to
  even (0.25 points; the pair still sums to 1). `eightrain_adapter.format_win_probability`.

For an explicit inspectable run, invoke `select_sog_candidates_live.py` once
with `--game-date "$SLATE"`, then pass that card to
`export_nhl_8rain_upload.py --props-csv CARD.csv --prop-market shots_on_goal`.
That selector-plus-export route replaces step 5; do not rerun selection before
exporting. The exporter runs the local validator before reporting success.

### Validation rules and candidate policy

Validation rules are data-integrity requirements: current canonical slate and
date, strict-prior prediction inputs, exact live catalog codes, unambiguous
team/player identity, valid market/side/line orientation, complete two-sided
markets, complementary probabilities, and duplicate prevention. They cannot
be relaxed to increase row count.

Candidate policy is configurable and versioned. EV/gap thresholds, selected
lines/sides, probability and price gates, per-player/per-game/per-slate limits,
market inclusion, and reference/challenger selection are policy choices; they
are not 8rain schema limits or daily prediction caps. The current default is
`backend/nhl/config/nhl_sog_active_candidate_policy_v1.json`. It remains active
until deliberately superseded. Walk-forward optimizer output is research-only
and never replaces it automatically.

To experiment without changing the active default, create an explicit versioned
policy JSON and pass it with `--policy-json path/to/nhl_sog_candidate_policy_v2.json`.
The JSON may use `thresholds_for_next_slate` with `min_ev` and `min_gap` for
each `side:line`; existing selector flags such as `--segment-disable`,
`--segment-max-price`, `--segment-min-model-prob`, `--max-per-player`,
`--max-per-game`, and `--max-per-slate` configure bounded variants. Write
alternate cards to separate paths and do not overwrite the active policy.

Manual additions or edits remain separately identifiable from automated
candidate rows. Reference and challenger identities must not be merged
ambiguously.

## Daily Sequence (From Upload Prep)

Step 1. Load environment vars in current shell.

```bash
set -a && source backend/.env && set +a
```

Step 2. Run NHL daily pipeline.

```bash
./bin/python -m backend.nhl.cli daily --with-odds
```

This is the canonical comprehensive runner. `bin/nhl_ops.sh daily` is its
wrapper. A READY `--with-odds` run ends with the cross-market capture and the 8rain upload file
(`--no-8rain-file` skips them; the scheduled runner uses it). Git retains removed `backend/nhl/scripts/nhl_all.sh`; the reported
historical `backend/nhl/scripts/cli.py` has no retained tracked Git object.
Neither is an independent current implementation.
Operational slate dates use Eastern Time (America/New_York). Omit `--with-odds` for an explicitly
odds-free run; no provider request is made in that case. An explicit phase can
be supplied with `--odds-phase EARLY`, `REFRESH`, or `FINAL_PREGAME`.

Prediction artifacts are made durable before the optional odds observation.
Odds evidence is append-only under
`artifacts/operational/nhl/odds_observations/`; mutable files under
`nhl/site/data/` are compatibility derivatives only. Valid-empty and unmatched
market responses do not block the run. Provider or malformed-response failures
produce `READY_WITH_ODDS_WARNING` while retaining independent predictions.
Roster evidence is stored separately under
`artifacts/operational/nhl/roster_observations/`.

The first-puck-aware EARLY/REFRESH/FINAL_PREGAME planner is provisional and
not attached to a LaunchAgent or scheduler. See
`docs/NHL Comprehensive Daily Capture Contract V1.md`.

Daily archive note:
- Copies per-slate artifacts into `backend/nhl/exports/odds_history/YYYY-MM-DD/`.
- Includes `sog_with_market.csv` and raw prediction snapshots (`sog_predictions_wide_calibrated.csv`, plus shadow file when present).
- `daily` also refreshes the SOG residual dataset and reconcile artifacts (default on) so replay/reconcile rows keep moving forward each day.
- Daily CLI also refreshes SOG reconcile artifacts (`tmp/nhl_sog_base_vs_betonline_*.csv/json`) and archives them per-slate for replay/testing continuity.

Step 3. Legacy SOG full-slate book-upload file (all rows; not the 8rain adapter).

```bash
./bin/python backend/nhl/scripts/export_sog_denali_book_upload.py
```

Step 3b (optional). Trigger bakeoff on larger slates only (`>=8` games).

```bash
SLATE=$(date +%F)
bin/nhl_bakeoff_trigger.sh --slate-date "$SLATE" --min-games 8
```

Behavior:
- Runs full bakeoff (including `--enable-base-v2-arm`) when game count is `>=8`.
- Prints `skip` and exits cleanly when game count is below threshold.

Step 4. Build candidate upload CSV (choose one profile).

The one-per-player cap in the default selector and the max-per-game/max-per-slate
settings in the conservative profile are policy defaults. They are not global
prediction-generation restrictions. Step 4c/4d and alternate arms are
testing/research profiles, not automatic active-policy replacements.

Matchup confirmation note (auto-enabled):
- Candidate cards now include opponent-history confirmation fields per pick:
  `matchup_confirmation_label`, `matchup_confirmation_score`,
  `matchup_prev_games_vs_opp`, `matchup_side_hit_rate_vs_opp`, and related context columns.
- Labels are: `real`, `mixed`, `likely_luck`, `low_sample`, `no_history`.
- To disable for a run: add `--disable-matchup-confirmation`.

#### 4a. Default daily upload (recommended)

```bash
SLATE=$(date +%F)
./bin/python backend/nhl/scripts/select_sog_candidates_live.py \
  --game-date "$SLATE" \
  --out-csv "tmp/cards/nhl_sog_card_${SLATE}.csv" \
  --out-json "tmp/cards/nhl_sog_card_${SLATE}_summary.json" \
  --segment-min-model-prob under:1.5=0.65 \
  --segment-max-price under:1.5=100 \
  --segment-min-ev-override over:2.5=0.15 \
  --segment-min-gap-override over:2.5=0.07 \
  --segment-min-ev-override under:2.5=0.19 \
  --segment-min-gap-override under:2.5=0.10 \
  --segment-max-price over:3.5=130 \
  --emit-book-upload \
  --book-upload-out-csv backend/nhl/data/processed/sog_candidate_book_upload.csv \
  --book-upload-max-fair-favorite -300
```

#### 4b. Conservative daily upload (smaller/slower card)

```bash
SLATE=$(date +%F)
./bin/python backend/nhl/scripts/select_sog_candidates_live.py \
  --policy-json backend/nhl/config/nhl_sog_active_candidate_policy_v1.json \
  --game-date "$SLATE" \
  --min-train-wilson-lb 0.50 \
  --segment-disable over:3.5 \
  --segment-min-model-prob under:1.5=0.65 \
  --segment-max-price under:1.5=100 \
  --max-per-game 4 \
  --max-per-slate 60 \
  --out-csv "tmp/cards/nhl_sog_card_${SLATE}.csv" \
  --out-json "tmp/cards/nhl_sog_card_${SLATE}_summary.json" \
  --emit-book-upload \
  --book-upload-out-csv backend/nhl/data/processed/sog_candidate_book_upload.csv \
  --book-upload-max-fair-favorite -300
```

#### 4c. Executable-reconciled profile (testing path)

```bash
SLATE=$(date +%F)
./bin/python backend/nhl/scripts/select_sog_candidates_live.py \
  --policy-json tmp/analysis/walkforward_exec/nhl_sog_walkforward_exec_summary.json \
  --game-date "$SLATE" \
  --segment-disable over:3.5 \
  --segment-disable under:1.5 \
  --out-csv "tmp/cards/nhl_sog_card_${SLATE}_exec_midgate.csv" \
  --out-json "tmp/cards/nhl_sog_card_${SLATE}_exec_midgate_summary.json" \
  --emit-book-upload \
  --book-upload-out-csv backend/nhl/data/processed/sog_candidate_book_upload.csv \
  --book-upload-max-fair-favorite -300
```

#### 4d. Recency + over-shrink shadow profile (no upload overwrite)

Builds a 30-day recency policy for the slate date, then runs a shadow card with
segment alpha shrink (`over:1.5=0.25`, `over:2.5=0.40`) and writes outputs only
to `tmp/analysis/cards_shadow/`.

```bash
SLATE=$(date +%F)

./bin/python backend/nhl/scripts/build_sog_recency_policy_json.py \
  --rows-csv tmp/nhl_sog_base_vs_betonline_rows.csv \
  --as-of-date "$SLATE" \
  --window-days 30 \
  --min-train-rows-per-segment 25 \
  --fallback-policy-json backend/nhl/config/nhl_sog_active_candidate_policy_v1.json \
  --out-json "tmp/analysis/cards_shadow/nhl_sog_policy_${SLATE}_4d_recency30.json"

./bin/python backend/nhl/scripts/select_sog_candidates_live.py \
  --market-csv nhl/site/data/sog_with_market.csv \
  --policy-json "tmp/analysis/cards_shadow/nhl_sog_policy_${SLATE}_4d_recency30.json" \
  --game-date "$SLATE" \
  --segment-alpha over:1.5=0.25 \
  --segment-alpha over:2.5=0.40 \
  --segment-min-model-prob under:1.5=0.65 \
  --segment-max-price under:1.5=100 \
  --segment-max-price over:3.5=130 \
  --out-csv "tmp/analysis/cards_shadow/nhl_sog_card_${SLATE}_4d_shadow.csv" \
  --out-json "tmp/analysis/cards_shadow/nhl_sog_card_${SLATE}_4d_shadow_summary.json"
```

Daily sequence note: Steps 5-9 appear later in this file after the analysis/testing command sections.

### Slate Run Note (2026-03-14)

Wager-history reconciliation note:

- Wagers placed before `08:30` used:

```bash
SLATE=2026-03-14
./bin/python backend/nhl/scripts/select_sog_candidates_live.py \
  --policy-json backend/nhl/config/nhl_sog_active_candidate_policy_v1.json \
  --game-date "$SLATE" \
  --segment-disable over:1.5 \
  --segment-disable over:2.5 \
  --segment-disable over:3.5 \
  --segment-min-model-prob under:1.5=0.65 \
  --segment-max-price under:1.5=100 \
  --segment-min-ev-override under:2.5=0.19 \
  --segment-min-gap-override under:2.5=0.10 \
  --segment-min-ev-override under:3.5=0.20 \
  --segment-min-gap-override under:3.5=0.10 \
  --max-per-game 4 \
  --max-per-slate 60 \
  --out-csv "tmp/cards/nhl_sog_card_${SLATE}.csv" \
  --out-json "tmp/cards/nhl_sog_card_${SLATE}_summary.json" \
  --emit-book-upload \
  --book-upload-out-csv backend/nhl/data/processed/sog_candidate_book_upload.csv \
  --book-upload-max-fair-favorite -300
```

- Wagers placed after `08:30` used `Step 4a` (default daily upload).

## Executable-Reconciled Policy (Proposed Path)

1. Rebuild walk-forward thresholds using executable two-sided prices and realized PnL objective.

```bash
./bin/python backend/nhl/scripts/optimize_sog_entry_thresholds_walkforward_executable.py \
  --rows-csv tmp/nhl_sog_base_vs_betonline_rows.csv \
  --odds-root backend/nhl/exports/odds_history \
  --bookmaker betonlineag \
  --market-key player_shots_on_goal \
  --from-date 2025-10-07 \
  --to-date 2026-03-08 \
  --warmup-days 30 \
  --reopt-every-days 1 \
  --min-train-rows 80 \
  --objective realized_pnl \
  --objective-slippage-cents 5 \
  --out-picks-csv tmp/analysis/walkforward_exec/nhl_sog_walkforward_exec_selected.csv \
  --out-threshold-history-csv tmp/analysis/walkforward_exec/nhl_sog_walkforward_exec_threshold_history.csv \
  --out-summary-json tmp/analysis/walkforward_exec/nhl_sog_walkforward_exec_summary.json
```

2. Run slate selection from executable-reconciled policy (mid-gate profile currently used in testing).

```bash
SLATE=$(date +%F)
./bin/python backend/nhl/scripts/select_sog_candidates_live.py \
  --policy-json tmp/analysis/walkforward_exec/nhl_sog_walkforward_exec_summary.json \
  --game-date "$SLATE" \
  --segment-disable over:3.5 \
  --segment-disable under:1.5 \
  --out-csv "tmp/cards/nhl_sog_card_${SLATE}_exec_midgate.csv" \
  --out-json "tmp/cards/nhl_sog_card_${SLATE}_exec_midgate_summary.json" \
  --emit-book-upload \
  --book-upload-out-csv backend/nhl/data/processed/sog_candidate_book_upload.csv \
  --book-upload-max-fair-favorite -300
```

## Truth Scoreboard (Executable + Placed Stream)

Use this to produce one scoreboard that shows:
- executable ROI at 0c/5c by policy
- selected vs executable match rate
- placed-stream alignment metrics from anchored reconcile

```bash
./bin/python backend/nhl/scripts/build_sog_truth_scoreboard.py \
  --rows-csv tmp/nhl_sog_base_vs_betonline_rows.csv \
  --odds-root backend/nhl/exports/odds_history \
  --bookmaker betonlineag \
  --market-key player_shots_on_goal \
  --from-date 2025-10-07 \
  --to-date 2026-03-12 \
  --slippage-cents-grid 0,5,10 \
  --strategy baseline=tmp/nhl_sog_walkforward_threshold_history.csv \
  --strategy exec_reconciled=tmp/analysis/walkforward_exec/nhl_sog_walkforward_exec_threshold_history.csv \
  --anchored-summary-json tmp/analysis/anchored_reconcile/anchored_reconcile_summary.json \
  --out-csv tmp/analysis/sog_truth_scoreboard.csv \
  --out-json tmp/analysis/sog_truth_scoreboard.json
```

## Challenger Foundation Scoreboard (Base Prob vs Residual Prob)

Use this when evaluating challenger model foundations on the same holdout population.

1. Build comparable rows from month-end holdout probabilities.

```bash
./bin/python backend/nhl/scripts/build_sog_rows_from_holdout_probs.py \
  --in-csv tmp/nhl_sog_market_residual_monthend14_holdout_rows.csv \
  --model-prob-col p_base \
  --out-csv tmp/analysis/challenger/rows_base_prob_monthend14.csv

./bin/python backend/nhl/scripts/build_sog_rows_from_holdout_probs.py \
  --in-csv tmp/nhl_sog_market_residual_monthend14_holdout_rows.csv \
  --model-prob-col p_model \
  --out-csv tmp/analysis/challenger/rows_residual_prob_monthend14.csv
```

2. Optimize executable thresholds for each foundation.

```bash
./bin/python backend/nhl/scripts/optimize_sog_entry_thresholds_walkforward_executable.py \
  --rows-csv tmp/analysis/challenger/rows_base_prob_monthend14.csv \
  --odds-root backend/nhl/exports/odds_history \
  --bookmaker betonlineag \
  --market-key player_shots_on_goal \
  --from-date 2025-10-18 \
  --to-date 2026-02-28 \
  --warmup-days 30 \
  --reopt-every-days 1 \
  --min-train-rows 80 \
  --objective realized_pnl \
  --objective-slippage-cents 5 \
  --out-picks-csv tmp/analysis/challenger/base_prob_exec_selected.csv \
  --out-threshold-history-csv tmp/analysis/challenger/base_prob_exec_threshold_history.csv \
  --out-summary-json tmp/analysis/challenger/base_prob_exec_summary.json

./bin/python backend/nhl/scripts/optimize_sog_entry_thresholds_walkforward_executable.py \
  --rows-csv tmp/analysis/challenger/rows_residual_prob_monthend14.csv \
  --odds-root backend/nhl/exports/odds_history \
  --bookmaker betonlineag \
  --market-key player_shots_on_goal \
  --from-date 2025-10-18 \
  --to-date 2026-02-28 \
  --warmup-days 30 \
  --reopt-every-days 1 \
  --min-train-rows 80 \
  --objective realized_pnl \
  --objective-slippage-cents 5 \
  --out-picks-csv tmp/analysis/challenger/residual_prob_exec_selected.csv \
  --out-threshold-history-csv tmp/analysis/challenger/residual_prob_exec_threshold_history.csv \
  --out-summary-json tmp/analysis/challenger/residual_prob_exec_summary.json
```

3. Build challenger scoreboard (supports strategy-specific rows via `@ROWS_CSV`).

```bash
./bin/python backend/nhl/scripts/build_sog_truth_scoreboard.py \
  --rows-csv tmp/analysis/challenger/rows_base_prob_monthend14.csv \
  --odds-root backend/nhl/exports/odds_history \
  --bookmaker betonlineag \
  --market-key player_shots_on_goal \
  --from-date 2025-10-18 \
  --to-date 2026-02-28 \
  --slippage-cents-grid 0,5,10 \
  --strategy base_prob=tmp/analysis/challenger/base_prob_exec_threshold_history.csv@tmp/analysis/challenger/rows_base_prob_monthend14.csv \
  --strategy residual_prob=tmp/analysis/challenger/residual_prob_exec_threshold_history.csv@tmp/analysis/challenger/rows_residual_prob_monthend14.csv \
  --anchored-summary-json tmp/analysis/anchored_reconcile/_skip.json \
  --out-csv tmp/analysis/challenger/sog_truth_scoreboard_monthend14.csv \
  --out-json tmp/analysis/challenger/sog_truth_scoreboard_monthend14.json
```

## Segment Toggle Shadow Run (Baseline vs New)

Runbook note:
- This and the following sections are optional analysis/testing lanes.
- Daily runbook numbering resumes at `Step 5` later in the file.

Use this when testing policy toggles for diagnostics.
This writes a shadow card only (no candidate-upload overwrite).

```bash
SLATE=$(date +%F)

# baseline (already used in production path)
./bin/python backend/nhl/scripts/select_sog_candidates_live.py \
  --game-date "$SLATE" \
  --out-csv "tmp/cards/nhl_sog_card_${SLATE}.csv" \
  --out-json "tmp/cards/nhl_sog_card_${SLATE}_summary.json"

# toggled shadow card for reconcile
./bin/python backend/nhl/scripts/select_sog_candidates_live.py \
  --game-date "$SLATE" \
  --out-csv "tmp/analysis/cards_shadow/nhl_sog_card_${SLATE}_toggles.csv" \
  --out-json "tmp/analysis/cards_shadow/nhl_sog_card_${SLATE}_toggles_summary.json" \
  --segment-min-model-prob under:1.5=0.65 \
  --segment-max-price under:1.5=100 \
  --segment-min-ev-override over:2.5=0.15 \
  --segment-min-gap-override over:2.5=0.07 \
  --segment-min-ev-override under:2.5=0.19 \
  --segment-min-gap-override under:2.5=0.10 \
  --segment-max-price over:3.5=130
```

`under:3.5` is re-enabled here via policy defaults (no segment override clamp).

Optional stricter `over:3.5` control:

```bash
# replace --segment-max-price over:3.5=130 with:
--segment-disable over:3.5
```

Quick reconcile (baseline vs toggles):

```bash
SLATE=$(date +%F)
./bin/python - <<'PY'
import pandas as pd
from pathlib import Path

slate = __import__("os").environ.get("SLATE")
base = Path(f"tmp/cards/nhl_sog_card_{slate}.csv")
tog = Path(f"tmp/analysis/cards_shadow/nhl_sog_card_{slate}_toggles.csv")
b = pd.read_csv(base)
t = pd.read_csv(tog)
print("baseline rows:", len(b), "toggle rows:", len(t))
print("\nbaseline segments:\n", b["segment"].value_counts().sort_index().to_string())
print("\ntoggle segments:\n", t["segment"].value_counts().sort_index().to_string())
PY
```

## Arm Bakeoff (Base vs Calibrated vs Base_V2 vs Defense Blend vs Residual vs Full Refit)

Use this to generate shadow candidate-card arms for the same slate plus one overlap report.

```bash
SLATE=$(date +%F)
PYTHONPATH=. ./bin/python backend/nhl/scripts/run_sog_candidate_arm_bakeoff.py --slate-date "$SLATE"
```

Strict mode (require calibration success, fail if any arm fails):

```bash
SLATE=$(date +%F)
PYTHONPATH=. ./bin/python backend/nhl/scripts/run_sog_candidate_arm_bakeoff.py --slate-date "$SLATE" --strict-calibration --strict-arms
```

Optional residual arm controls:

```bash
SLATE=$(date +%F)
PYTHONPATH=. ./bin/python backend/nhl/scripts/run_sog_candidate_arm_bakeoff.py \
  --slate-date "$SLATE" \
  --residual-history-rows-csv tmp/nhl_sog_base_vs_betonline_rows.csv \
  --residual-min-train-rows-per-line 400 \
  --residual-blend-alpha 1.0
```

Optional `base_v2_calibrated` arm (strengthen base with team-env + opponent-suppression + game-state adjustments, then calibrate):

```bash
SLATE=$(date +%F)
PYTHONPATH=. ./bin/python backend/nhl/scripts/run_sog_candidate_arm_bakeoff.py \
  --slate-date "$SLATE" \
  --enable-base-v2-arm \
  --base-v2-features-csv "backend/nhl/exports/daily/sog_features/sog_features_${SLATE}_denali.csv" \
  --base-v2-history-from-date 2025-10-01 \
  --base-v2-ridge-alpha 25 \
  --base-v2-half-life-days 45 \
  --base-v2-min-train-rows 5000 \
  --base-v2-min-multiplier 0.75 \
  --base-v2-max-multiplier 1.30 \
  --base-v2-min-coverage-weight 0.50
```

Optional full-refit arm controls (shadow only):

```bash
SLATE=$(date +%F)
PYTHONPATH=. ./bin/python backend/nhl/scripts/run_sog_candidate_arm_bakeoff.py \
  --slate-date "$SLATE" \
  --full-refit-dataset-csv backend/nhl/data/analysis/sog_poisson_residual_dataset_season_2025.csv \
  --full-refit-odds-root backend/nhl/exports/odds_history \
  --full-refit-bookmaker betonlineag \
  --full-refit-features-csv "backend/nhl/exports/daily/sog_features/sog_features_${SLATE}_denali.csv" \
  --full-refit-min-train-rows-per-line 400 \
  --full-refit-blend-alpha 1.0
```

Disable residual arm:

```bash
SLATE=$(date +%F)
PYTHONPATH=. ./bin/python backend/nhl/scripts/run_sog_candidate_arm_bakeoff.py --slate-date "$SLATE" --disable-residual-arm
```

Disable full-refit arm:

```bash
SLATE=$(date +%F)
PYTHONPATH=. ./bin/python backend/nhl/scripts/run_sog_candidate_arm_bakeoff.py --slate-date "$SLATE" --disable-full-refit-arm
```

Standalone `base_v2` scorer (writes shadow wide CSV + optional holdout diagnostics):

```bash
SLATE=$(date +%F)
set -a; source backend/.env; set +a
PYTHONPATH=. ./bin/python backend/nhl/scripts/score_sog_poisson_base_v2_shadow.py \
  --in "backend/nhl/exports/daily/sog_features/sog_features_${SLATE}_denali.csv" \
  --out "tmp/analysis/challenger/sog_predictions_wide_base_v2_shadow_${SLATE}.csv" \
  --slate-date "$SLATE" \
  --history-from-date 2025-10-01 \
  --ridge-alpha 25 \
  --half-life-days 45 \
  --min-train-rows 5000 \
  --min-multiplier 0.75 \
  --max-multiplier 1.30 \
  --min-coverage-weight 0.50 \
  --eval-holdout-days 21 \
  --summary-json "tmp/analysis/challenger/sog_predictions_wide_base_v2_shadow_${SLATE}_summary.json"
```

Outputs:
- `tmp/analysis/arm_bakeoff/YYYY-MM-DD/base/nhl_sog_card_base.csv`
- `tmp/analysis/arm_bakeoff/YYYY-MM-DD/calibrated/nhl_sog_card_calibrated.csv`
- `tmp/analysis/arm_bakeoff/YYYY-MM-DD/base_v2_calibrated/nhl_sog_card_base_v2_calibrated.csv`
- `tmp/analysis/arm_bakeoff/YYYY-MM-DD/defense_blend_calibrated/nhl_sog_card_defense_blend_calibrated.csv`
- `tmp/analysis/arm_bakeoff/YYYY-MM-DD/residual_prob/nhl_sog_card_residual_prob.csv`
- `tmp/analysis/arm_bakeoff/YYYY-MM-DD/full_refit_prob/nhl_sog_card_full_refit_prob.csv`
- `tmp/analysis/arm_bakeoff/YYYY-MM-DD/nhl_sog_arm_bakeoff_YYYY-MM-DD.json`

## Pick Waterfall (Feature Influence)

Use this to explain one pick step-by-step (`offense -> defense -> calibration -> final fair odds`).

```bash
SLATE=$(date +%F)
PYTHONPATH=. ./bin/python backend/nhl/scripts/explain_sog_pick_waterfall.py \
  --slate-date "$SLATE" \
  --arm defense_blend_calibrated \
  --player-id 8482702 \
  --game-id 2025021018 \
  --line 1.5 \
  --side under \
  --out-json "tmp/analysis/arm_bakeoff/${SLATE}/defense_blend_calibrated/stankoven_waterfall.json"
```

Model-features-only read:
- Use `waterfall.fair_precal_american` and `waterfall.p_side_precal` from the JSON.
- Ignore `waterfall.fair_postcal_american` / `delta_side_prob_calibration` when you do not want calibration influence.

## Defense Model-Only Upload (No Calibration)

Use defense model outputs only (no segmented calibration), then build/upload candidates.

```bash
SLATE=$(date +%F)

# assumes bakeoff was already run for this slate (creates sog_predictions_shadow_wide.csv)
PYTHONPATH=. ./bin/python backend/nhl/scripts/build_sog_with_market.py \
  --pred "tmp/analysis/arm_bakeoff/${SLATE}/sog_predictions_shadow_wide.csv" \
  --names "backend/nhl/exports/daily/names/names_${SLATE}.csv" \
  --odds-json nhl/site/data/odds_latest.json \
  --out "tmp/analysis/arm_bakeoff/${SLATE}/defense_raw/sog_with_market_defense_raw.csv" \
  --unmatched "tmp/analysis/arm_bakeoff/${SLATE}/defense_raw/unmatched_sog_defense_raw.csv" \
  --slate-date "$SLATE"

PYTHONPATH=. ./bin/python backend/nhl/scripts/select_sog_candidates_live.py \
  --market-csv "tmp/analysis/arm_bakeoff/${SLATE}/defense_raw/sog_with_market_defense_raw.csv" \
  --policy-json backend/nhl/config/nhl_sog_active_candidate_policy_v1.json \
  --game-date "$SLATE" \
  --out-csv "tmp/analysis/arm_bakeoff/${SLATE}/defense_raw/nhl_sog_card_defense_raw.csv" \
  --out-json "tmp/analysis/arm_bakeoff/${SLATE}/defense_raw/nhl_sog_card_defense_raw_summary.json" \
  --emit-book-upload \
  --book-upload-out-csv backend/nhl/data/processed/sog_candidate_book_upload.csv \
  --book-upload-max-fair-favorite -300
```

Daily sequence handoff:
- `Step 4` (including `4a/4b/4c/4d`) appears earlier in this file under `Daily Sequence (From Upload Prep)`.
- Sections between that Step 4 block and Step 5 are optional analysis/testing lanes.

Step 5. Upload candidate CSV to the grading tool.

```text
backend/nhl/data/processed/sog_candidate_book_upload.csv
```

Step 6. After games are final, download grader CSV for analysis.

```text
Example: /Users/jerrystrain/Downloads/8rainstation_daily_YYYY_MM_DD.csv
```

Step 6.5. Split the combined grader CSV into per-league files (NHL + MLB, same source file).

Preferred (auto-pick newest grader CSV in Downloads):

```bash
GRADER_CSV="$(ls -t ~/Downloads/8rainstation_daily_*.csv | head -n 1)"
[ -n "$GRADER_CSV" ] || { echo "No grader CSV found in ~/Downloads"; exit 1; }
./bin/python backend/scripts/split_grader_csv_by_sport.py --in-csv "$GRADER_CSV"
```

Outputs:
- `tmp/graded/8rainstation_daily_YYYY-MM-DD_nhl.csv`
- `tmp/graded/8rainstation_daily_YYYY-MM-DD_mlb.csv`
- `tmp/graded/8rainstation_daily_YYYY-MM-DD_split_summary.json`

Step 7. Summarize graded NHL SOG results from the NHL split CSV.

Preferred (auto-pick newest grader CSV in Downloads):

```bash
GRADER_CSV="$(ls -t ~/Downloads/8rainstation_daily_*.csv | head -n 1)"
[ -n "$GRADER_CSV" ] || { echo "No grader CSV found in ~/Downloads"; exit 1; }
./bin/python backend/scripts/split_grader_csv_by_sport.py --in-csv "$GRADER_CSV"
DATE_TAG="$(basename "$GRADER_CSV" .csv | sed 's/^8rainstation_daily_//' | tr '_' '-')"
NHL_SPLIT_CSV="tmp/graded/8rainstation_daily_${DATE_TAG}_nhl.csv"
./bin/python backend/nhl/scripts/summarize_nhl_grader_csv.py --in-csv "$NHL_SPLIT_CSV"
```

Manual (specific file path):

```bash
GRADER_CSV=/Users/jerrystrain/Downloads/8rainstation_daily_YYYY_MM_DD.csv
./bin/python backend/scripts/split_grader_csv_by_sport.py --in-csv "$GRADER_CSV"
NHL_SPLIT_CSV=tmp/graded/8rainstation_daily_YYYY-MM-DD_nhl.csv
./bin/python backend/nhl/scripts/summarize_nhl_grader_csv.py --in-csv "$NHL_SPLIT_CSV"
```

Outputs:
- `tmp/graded/nhl_sog_graded_YYYY-MM-DD.csv`
- `tmp/graded/nhl_sog_graded_YYYY-MM-DD_summary.json`

Step 8. Run anchored reevaluation from `2026-03-04` through latest graded day (post-grade diagnostics only; does not change Step 4 candidate generation/upload).
   - Compares placed wagers against: `baseline`, `b_conservative`, `toggles_cap`, `toggles_disable_over35`.
   - Baseline is operationally locked for the current stretch; use this to measure truth, not to claim promotion.

```bash
ANCHOR_FROM=2026-03-04
./bin/python backend/nhl/scripts/anchored_reconcile_sog_graded_policy.py \
  --anchor-from "$ANCHOR_FROM"
```

Optional explicit end date:

```bash
ANCHOR_FROM=2026-03-04
ANCHOR_TO=$(date +%F)
./bin/python backend/nhl/scripts/anchored_reconcile_sog_graded_policy.py \
  --anchor-from "$ANCHOR_FROM" \
  --anchor-to "$ANCHOR_TO"
```

Outputs:
- `tmp/analysis/anchored_reconcile/anchored_reconcile_summary.json`
- `tmp/analysis/anchored_reconcile/anchored_reconcile_rows.csv`

Step 9. Run live truth gate (uses placed+graded wagers only) before upload decisions.

```bash
./bin/python backend/nhl/scripts/live_truth_gate_sog.py \
  --anchor-from 2026-03-04 \
  --window-days 7 \
  --min-segment-bets 20 \
  --min-segment-roi 0.0 \
  --max-calibration-gap-abs 0.08 \
  --min-overall-roi 0.0 \
  --emit-history \
  --out-json tmp/analysis/nhl_sog_live_truth_gate.json \
  --out-history-csv tmp/analysis/nhl_sog_live_truth_gate_history.csv
```

Outputs:
- `tmp/analysis/nhl_sog_live_truth_gate.json`
- `tmp/analysis/nhl_sog_live_truth_gate_history.csv`

Use `recommendation.recommended_segment_disable_args` from the JSON for `select_sog_candidates_live.py` if you want gate-enforced segment disables.

Step 9.5. Run explicit model-vs-fade check (post-grade accountability check).

```bash
make nhl-post-grade-fade-check
```

Outputs:
- `tmp/analysis/nhl_model_vs_fade_summary.json`
- `tmp/analysis/nhl_model_vs_fade_by_segment.csv`
- `tmp/analysis/nhl_model_vs_fade_rows.csv`

Interpretation note:
- Treat this as the primary truth check for segment behavior.
- Do not claim model improvement unless this report shows sustained positive delta vs fade on adequate sample.

## Line Moved (Pass/Fail)

Use this when the live book line/price moved after card generation.

Rules:
- Keep the same candidate side+line.
- Re-evaluate against the current book implied probability.
- Pass only if both hold:
  - `gap = model_side_prob - market_side_prob >= min_gap(segment)`
  - `ev = (model_side_prob / market_side_prob) - 1 >= min_ev(segment)`

Current frozen active policy from `backend/nhl/config/nhl_sog_active_candidate_policy_v1.json`:
- `min_ev = 3%` for all segments.
- `min_gap` by segment:
  - `over:1.5 = 4%`
  - `over:2.5 = 0%`
  - `over:3.5 = 0%`
  - `under:1.5 = 2%`
  - `under:2.5 = 8%`
  - `under:3.5 = 4%`

Examples:
- `under:2.5` with model `45%`, market `36%` -> gap `9%` (pass gap), EV `25%` (pass EV) -> PASS.
- `under:2.5` with model `45%`, market `38%` -> gap `7%` (fail gap) -> FAIL.
- `over:3.5` with model `26%`, market `22%` -> gap `4%` (pass; min gap 0), EV `18.2%` (pass) -> PASS.

## Policy Refresh (As Needed)

1. Reconcile model rows vs BetOnline to produce row-level report.

```bash
./bin/python -m backend.nhl.scripts.reconcile_sog_base_vs_betonline_by_month --from-date 2025-10-07 --to-date $(date +%F) --out-csv tmp/nhl_sog_base_vs_betonline_monthly.csv --out-json tmp/nhl_sog_base_vs_betonline_monthly.json --out-rows-csv tmp/nhl_sog_base_vs_betonline_rows.csv
```

2. Re-optimize walk-forward thresholds from row report.

```bash
./bin/python backend/nhl/scripts/optimize_sog_entry_thresholds_walkforward.py --rows-csv tmp/nhl_sog_base_vs_betonline_rows.csv --objective expected_roi --objective-slippage-cents 5 --out-picks-csv tmp/nhl_sog_walkforward_selected.csv --out-threshold-history-csv tmp/nhl_sog_walkforward_threshold_history.csv --out-summary-json tmp/nhl_sog_walkforward_research_summary.json
```

## Output Paths

- Full upload CSV: `backend/nhl/data/processed/sog_denali_book_upload.csv`
- Candidate upload CSV: `backend/nhl/data/processed/sog_candidate_book_upload.csv`
- Dated candidate card CSV: `tmp/cards/nhl_sog_card_YYYY-MM-DD.csv`
- Dated candidate card summary JSON: `tmp/cards/nhl_sog_card_YYYY-MM-DD_summary.json`
- Candidate selection summary: `tmp/nhl_sog_live_candidates_summary.json`
- Graded daily cleaned rows: `tmp/graded/nhl_sog_graded_YYYY-MM-DD.csv`
- Graded daily summary: `tmp/graded/nhl_sog_graded_YYYY-MM-DD_summary.json`
- Anchored reevaluation summary: `tmp/analysis/anchored_reconcile/anchored_reconcile_summary.json`
- Anchored reevaluation rows: `tmp/analysis/anchored_reconcile/anchored_reconcile_rows.csv`
- Model vs fade summary: `tmp/analysis/nhl_model_vs_fade_summary.json`
- Model vs fade by segment: `tmp/analysis/nhl_model_vs_fade_by_segment.csv`
- Frozen active policy: `backend/nhl/config/nhl_sog_active_candidate_policy_v1.json`
- Research optimizer output: `tmp/nhl_sog_walkforward_research_summary.json`
- Reconciliation rows: `tmp/nhl_sog_base_vs_betonline_rows.csv`
- Reconciliation monthly summary: `tmp/nhl_sog_base_vs_betonline_monthly.csv`

## 8rain Station Export (Two Layers)

Raw prediction decision ledgers remain the rich internal layer. Keep optional
selection policy, model context, market fields, mapping status, and run
artifacts there. The 8rain adapter is the
thin upload layer and writes exactly:

`LEAGUE,DATE,HOME,AWAY,DOUBLEHEADER,SECTION,MARKET,SELECTOR,POINT,SIDE,WIN %`

Refresh the public NHL model-spec, team, and player catalogs before preparing an
operational CSV. Catalog responses and hashes are retained under
`artifacts/operational/nhl/8rain_catalog/`. The adapter uses catalog market and
player codes and maps NHL team abbreviations to the current 8rain team codes.
Current operational lanes are Moneyline V2 reference (Puck Line V1 reference
until the 2026-12-06 drop: no spread rows from the 2026-12-07 slate, P2.35),
and raw reference-model SOG, Points, and Saves. Points/Saves policy files and
the SOG active policy remain optional filtered research workflows. Raw upload
does not require a matched quote, positive EV, positive model-market gap, or
candidate limits. Exact team/name catalog matching is preferred; a unique
normalized global name match may resolve stale team catalogs. Unmapped and
ambiguous identities remain in internal ledgers and are omitted from upload
with a mapping exception report. Challengers remain excluded. A lineage JSON
sits beside the thin CSV because the 11-column upload has no model-version
field.

The 8rain importer has manually accepted a four-row test CSV: 4/4 predictions
resolved (100%), per operator report. The report did not identify whether the
decimal or d-suffixed American test file was uploaded. Therefore the operational
format has not changed; the adapter retains its last-known plain American
default until the operator identifies the accepted file. Both test files are
under `artifacts/operational/nhl/8rain_test/` and are NON-OPERATIONAL / TEST
ONLY. They use Sep 30 rows and must not be treated as current-slate exports.

Operational exports must use the current slate. A prior-day CSV is allowed only
for schema testing, importer testing, or diagnostics, and must be explicitly
classified `TEST_ONLY_NON_OPERATIONAL` in its lineage report. The exporter
rejects a non-current slate unless `--test-only` is supplied, and that mode
requires `--report-json` so the classification is retained.

Before a current-slate export, require today's normal daily pipeline, a
canonical current slate, the intended fresh market observation, predictions
bound to that slate, and successful live-catalog/local validation. Unmapped or
ambiguous player identities remain excluded and reported; that mapping gap does
not cap or restrict predictions globally.

For each slate, run the normal `daily --with-odds` pipeline and complete a
successful cross-market AUTO, MIDDAY, FINAL_PREGAME, or REFRESH capture. The
preferred export command resolves the newest valid current-day capture by its
retained capture timestamp, regardless of phase, and reuses a verified 8rain
NHL catalog already fetched on the same New York date. If none exists, it fetches
the three public NHL catalog resources, validates NHL identity and bundle hashes,
and retains an immutable catalog package before mapping. An older-day catalog is
never silently treated as current; a failed current-day fetch stops the export.

```bash
bin/nhl_ops.sh eight-rain-export --latest-refresh
```

`--latest-refresh` remains as a backward-compatible command name. The clearer
`--latest-capture` alias selects the same package. For explicit, reproducible
historical/replay/debug selection, supply the complete immutable package path
(example only; replace it with the retained path for the intended run):

```bash
bin/nhl_ops.sh eight-rain-export --package "/absolute/path/to/immutable/REFRESH/package"
```

The command prints the resolved package, state prefix, ET slate, and catalog
package/use mode before exporting. It writes raw decision ledgers for SOG,
Points, and Saves without candidate filters, then builds and validates one
current-slate Moneyline/SOG/Points/Saves reference CSV (Puck Line dropped from
the 2026-12-07 slate). It prints the
immutable CSV and lineage paths. Current slate is required. Challenger rows
remain excluded, and the export never uploads externally. Scheduled runs
upload the newest file afterwards (step 04, P2.117); after a manual export, run
`upload_nhl_8rain_station.py` once the CSV and lineage report are reviewed.

## Source Control Noise Control (Local Only)

Use this when tracked run-artifact files keep showing in VS Code `Changes`.
This hides local churn without deleting files and without dummy commits.

Set `skip-worktree` on common NHL artifact files:

```bash
git update-index --skip-worktree \
  nhl/site/data/events_today.json \
  nhl/site/data/odds_latest.json \
  nhl/site/data/odds_nhl_playerprops_today.json \
  nhl/site/data/points_with_market.csv \
  nhl/site/data/saves_with_market.csv \
  nhl/site/data/sog_with_market.csv \
  nhl/site/data/unmatched_points.csv \
  nhl/site/data/unmatched_saves.csv \
  nhl/site/data/unmatched_sog.csv
```

Check which files are currently hidden (`S` prefix):

```bash
git ls-files -v | rg '^S '
```

Re-enable tracking for these files (when you actually want to commit one):

```bash
git update-index --no-skip-worktree \
  nhl/site/data/events_today.json \
  nhl/site/data/odds_latest.json \
  nhl/site/data/odds_nhl_playerprops_today.json \
  nhl/site/data/points_with_market.csv \
  nhl/site/data/saves_with_market.csv \
  nhl/site/data/sog_with_market.csv \
  nhl/site/data/unmatched_points.csv \
  nhl/site/data/unmatched_saves.csv \
  nhl/site/data/unmatched_sog.csv
```

## Odds History Backfill (SOG-only)

```bash
./bin/python backend/nhl/scripts/backfill_nhl_oddsapi_history.py --season 2025 --to-date 2026-03-01 --markets player_shots_on_goal_alternate --regions us --max-days 10 --sleep-ms 250
```

Writes to:

- `backend/nhl/exports/odds_history/YYYY-MM-DD/*`
