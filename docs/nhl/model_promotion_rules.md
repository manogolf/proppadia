# NHL model promotion and retirement rules

Status: **adopted by the operator 2026-10-25.** Applied by review; not yet enforced by code
(see "Not yet automated").
These rules decide when a candidate replaces a production model, when a shadow
is retired, and how an improvement-log entry closes. The operator approves
every production change; the rules make the evidence for that decision fixed
in advance, so it does not depend on one good day.

## Evidence that counts

- **Governed grades only:** the same graders as the daily performance summary
  and the weekly evaluation (each player-game graded once, from its latest
  pregame prediction).
- **Paired comparison:** candidate and production scored on the same
  player-games and lines. Unpaired records (different populations) do not
  count toward promotion.
- **Probability quality first:** Brier score and log loss on P(over) decide;
  W/L is reported but never decides on its own. A model can win more picks and
  still be worse calibrated.
- **Uncertainty:** paired differences use a bootstrap clustered by slate date
  (5,000 resamples); "better" means the 95% interval excludes zero.
- **Data health:** the player performance pulse and integrity checks must PASS
  for the window. A window with a known data defect is excluded and noted.

## Routes to production

### A. New model or changed recipe (challenger)
All of these must hold:
1. Runs as a shadow for at least **4 weekly evaluations** and at least
   **2,000 paired settled lines** (SOG, Points) or **100 paired games**
   (Moneyline, Puck Line).
2. Paired Brier **and** log loss better than production, both intervals
   excluding zero, over the whole window.
3. Better or equal in at least 3 of the last 4 weeks (no single-week fluke).
4. No line-and-side segment (for example SOG 2.5 OVER) worse than production
   by more than 2 Brier points with n >= 200.
5. Reproducible fit (two refits identical), frozen artifact with its own model
   identity, and a one-step rollback to the current production artifact.
6. Live parity check on a current slate: no invalid predictions, no ladder
   crossings, and a review of side flips.

### B. Source-data correction (same recipe, corrected inputs)
Used when training or live data were wrong, as with the PP-TOI refit
(2026-10-24). No shadow period:
1. Same features, recipe and hyperparameters; only the corrected data differ.
2. Holdout and retrospective scores no worse than production, and better on
   the corrected feature's segments.
3. Reproducibility, new model identity, rollback, and live parity as in A5–A6.

### C. Calibration layer (post-processing an existing model)
1. Fitted only on graded rows strictly before the evaluation window.
2. Runs as a shadow for at least 2 weekly evaluations; paired Brier and log
   loss better than the uncalibrated model with intervals excluding zero.
3. Does not change which side is picked for more than 10% of lines without a
   review of those flips.

## Retirement
- A shadow that is not better than production on paired Brier in any of
  **8 consecutive weekly evaluations** is proposed for retirement.
- A shadow that cannot be paired with production (missing captures,
  identities) for 4 weeks is proposed for retirement or repair.
- Retired shadows keep their history; only daily scoring stops.

## Improvement-log entries
- Each entry (`docs/nhl/model_improvement_log.md`) moves OPEN -> TESTING when
  a specific fix is running as a shadow, and to PROMOTED or REJECTED when
  route A, B or C decides.
- An entry unflagged for 3 weekly evaluations in a row is marked
  `OPEN_CLEAR_3_WEEKS`; the operator closes it as RESOLVED or keeps it on WATCH.
- One fix may close several entries; record the fix id on each.
- Segments are flagged at two levels (2026-10-28): all predictions, and
  two-sided lines only (picks whose line had the same book quoting Over and
  Under before the prediction; from 2026-10-10). Two-sided entries have
  `level: two_sided`, key prefix `two_sided|`, and show "(two-sided)" in the
  log. A two-sided entry is where the model meets a real market; weigh it
  first when choosing what to fix. Entries without `level` are all-predictions.
- Segments are measured on each lane's current production model only
  (2026-11-15): SOG HGB from 2026-10-25, Points from the first slate scored by
  the current model identity. Keys start with the model
  (`NHL_SOG_COUNT_HGB_V1|…`, `NHL_POINTS_HGB_<identity8>|…`), so a cutover
  starts new entries. Entries measured on rows that pooled retired models
  (IMP-001..033) are `RETIRED_MODEL`: history kept, never updated. On a
  future cutover, set the previous model's open entries to `RETIRED_MODEL`.

## Not yet automated
- Paired shadow-vs-production proper scores (the weekly report shows W/L for
  shadows today).
- Closing-line value. (The weekly report shows W/L, Brier and log loss on
  two-sided lines, and model vs market by gap band since 2026-10-28.)
- A promotion check that applies these rules and reports which candidates
  qualify.

## Operator decisions outside these routes
- **2026-12-13, SOG: the derived arm `MATCHUP_SOG` is production, on top of
  `NHL_SOG_COUNT_HGB_V2`; V2 alone is the fallback and stays graded, not
  retired.** Operator: "Switch to matchup sog." Route A was not complete: the
  arm had run live only since 2026-12-09 (11-16..12-08 scored after the fact)
  and its intervals reach zero. Paired vs V2 on two-sided lines,
  11-16..12-12, log loss x1000 [95%]: 1.5 -0.75 [-1.66, +0.17], 2.5 -0.54
  [-1.78, +0.83], 3.5 -1.17 [-2.82, +0.58]; better in 3, 3 and 4 of 4 weeks;
  no line and side worse by 2 Brier points. SOG 1.5 searches after a 1.5% fee, four books / all books:
  Over +9.6% (72) / -1.5% (104) vs V2 -2.1% (96) / -4.9% (117); Under +6.9%
  (148) / +2.9% (330) vs +7.0% (159) / -0.3% (358). Parity on eight runs of
  12-10..12-13: equal to the live shadow (max difference 5e-10), 0 invalid, 0
  ladder crossings, 3 to 7 side flips per run at 1.5. Identity
  `NHL_SOG_COUNT_HGB_V2_MATCHUP`. How it runs and rolls back: the capture
  contract, "Production SOG is MATCHUP_SOG on V2". First run: the first daily
  run after this commit on 2026-12-13; that day's 05:45 and 08:30 PT runs were V2.
- **2026-12-10, Points: the derived arm `MATCHUP_SEASON` is production, on top of
  `TOTALS_PPU_3S_MRL`; MRL alone is the fallback, not retired.** Operator: "for
  points I would like to override the 12-13 review and send the arm into
  production." Route C (two live weekly evaluations, 12-13 and 12-20) was not
  complete: the evidence is the retrospective 11-16..12-08 (scored from data
  before each slate) plus one live slate. Bootstrap 2026-12-09, paired vs MRL,
  5,000 slate resamples, x1000 [95%]: 0.5 all player-games log loss -1.06
  [-1.90, -0.31], Brier -0.49 [-0.88, -0.14]; two-sided 0.5 lines -1.59 [-2.75,
  -0.51]; 1.5 and 2.5 better with intervals reaching zero; better in 3 of 4
  weeks; no segment worse. ROI (four books, EV 0-30, 11-16..12-07): 0.5 Over
  +5.6% (680) vs +7.6% (664); 0.5 Under +0.5% (1,294) vs -2.7%; 1.5 Over +16.2%
  (289) vs +4.0% (273). Live 12-09 (107 player-games): log loss 0.5 0.5488 vs
  MRL 0.5557, 1.5 0.2401 vs 0.2410, 2.5 0.1319 vs 0.1344. Live parity, 12-10
  19:33 UTC capture through the production path: 557 players, equal to the live
  shadow output (max difference 0). How it runs: inside the daily run, after
  MRL scores the capture, `points_candidate_shadows.production_predictions`
  scores MATCHUP_SEASON (`"role": "PRODUCTION"`) and its probabilities are
  `points_predictions.csv`; identity `bd6ebcef…` = hash of MRL's `d4b46203…`
  with the arm name and frozen constants (`production_model_identity`), so its
  records stay apart from MRL's. If the step cannot score, the slate keeps MRL
  and the receipt's `production_model.derived` says `FALLBACK_TO_BASE_ARM`.
  Rollback: `PRODUCTION_DERIVED = None` in
  `backend/nhl/points_candidate_shadows.py`. First slate: the first daily run
  after this commit on 2026-12-10. The 12-13 and 12-20 reviews still read it
  against MRL (now its shadow) and 2f0824cf.
- **2026-12-06, Points: the shadow arm `TOTALS_PPU_3S_MRL` (`d4b46203…`) is
  production; the goals + assists model `2f0824cf…` is demoted to a shadow,
  not retired.** Operator: "promote now and demote current production to
  shadow. we don't want to repeat that mistake by retiring." Route A was not
  complete: the evidence is three retrospective weeks (11-16..12-05; the arm's
  live scores equal the retrospective scores wherever both exist), not four
  live shadow weeks. Paired vs 2f0824cf, x1000, 95% slate-clustered: log loss
  -4.31 ±1.93 / -2.16 ±1.94 / -1.33 ±1.30 at 0.5 / 1.5 / 2.5; Brier -1.80
  ±0.82 / -0.54 ±0.50 / -0.07 ±0.13; better in 3 of 3 weeks. ROI at the
  before-prediction best price, four books, market lines, EV 0+: 0.5 Over
  +6.1% (628) vs +4.3%; 0.5 Under -2.5% (1,202) vs -1.9%; 1.5 Over +5.6%
  (270) vs -10.3%. A4 tiers: no line-side worse; worse with n >= 200 only
  low-usage forwards at 2.5 (+0.07 ±1.85) and early-season players at 2.5
  (+0.87 ±3.36), both spanning zero; top defense at 0.5 worse with n = 59
  (+14.8 ±23.8). Calibration (walk-forward Platt) added nothing, so none.
  Live parity, 12-03..12-05 captures through the production path: equal to
  the live shadow output, 0 invalid, 0 ladder crossings; side flips vs
  2f0824cf at 0.5: 18 / 7 / 13, at 1.5: 1 / 0 / 0. How it runs: the arm scores
  each capture inside the daily run
  (`points_candidate_shadows.production_predictions`) and its probabilities
  are `points_predictions.csv`; the capture's own `predictions.csv` stays
  2f0824cf, graded beside it by `grade_nhl_points_candidate_shadows.py`. If
  the arm cannot score a slate, that slate keeps 2f0824cf and the receipt
  says `CAPTURE_MODEL_FALLBACK`. Rollback: `PRODUCTION_ARM = None` in
  `backend/nhl/points_candidate_shadows.py`. First slate: the first daily run
  after 2026-12-06 22:00 UTC (the 12-06 runs used 2f0824cf): the manual run
  `nhldaily_20261206T233822717308Z_0b0eb1da` (15:38 PT, 12-06 late games), READY, source
  PRODUCTION_ARM, 207 player-games, 0 crossings, MRL inputs matched 89.9%.
- **2026-11-16, Points: the same recipe refit on frames rebuilt with the
  restored 2024-25 Utah games (`2f0824cf…`) replaces `c940ae2f…` by route B.**
  Operator: the Utah restore is a data correction ("Utah was missing from the
  database"), so route B applies. Evidence (P2.46, P2.57): 2025 holdout -0.21
  [-0.56, 0.15] / -0.32 [-0.61, -0.02] / -0.11 [-0.27, 0.06] x1000 at 0.5 /
  1.5 / 2.5; live 2026-11-01..11-15 within noise (+0.31 / -0.11 / +0.18);
  two refits identical; routine-integration evidence refreshed. Live inputs
  unchanged (only 2024-25 prior totals differ). First slate 2026-11-16 (manual
  run 13:35 PT, before every game). The xG, relative-shot and three-season
  versions are input or scope changes and are not part of this decision.
- **2026-11-15, Points: the goals + assists model refit on corrected PP TOI
  (`c940ae2f…`) replaces `8cda6061…`** under the standing rule set the same
  day for SOG (operator "Yes, replace it"). Only `mean_pp_toi_last10` differs
  (recomputed from the NHL stats API values, P2.45). Evidence (P2.53): 2025
  holdout paired log loss x1000 +0.10 / +0.21 / -0.05 at 0.5 / 1.5 / 2.5, all
  intervals spanning zero; live 2026-11-01..11-14 -1.18 / +0.35 / +0.16, the
  same; two refits identical; routine-integration evidence (gate J) refreshed;
  live parity on the 2026-11-15 11:30 capture (249 rows): 0 invalid, 0 ladder
  crossings, 5 side flips at 0.5 (all near 50%). First slate 2026-11-15 (operator
  ran the daily manually at 12:41 PT; all games started later; no Points wagers placed).
- **2026-11-15, SOG: `NHL_SOG_COUNT_HGB_V2` replaces V1 without route B's
  "better on the corrected segments" gate.** Operator decision: "replace the
  v1 model with the corrected power play data. suggesting to keep a model with
  known bad data is unsupported no matter the results." V2 is V1's recipe,
  seasons and features refit after the PP TOI correction (NHL Backlog P2.45);
  only `pp_toi_avg_10` differs in its training frame. Evidence (P2.51): no
  worse than V1 on the 2026-01..04 holdout (paired +0.00004, interval spans
  zero) or live 2026-10-25..11-14 (V2 - V1 -0.0008, interval spans zero);
  two refits identical; own identity and artifact; live parity on the
  2026-11-15 slate (0 invalid, 0 ladder crossings, 6 side flips at 1.5, all
  near 50%). Rollback: `NHL_SOG_HGB_VERSION=V1`. First V2 slate 2026-11-15 (switched before the 11:30 PT run; all games that day started later).
  Standing rule from this decision: a model trained on data later found
  defective is replaced by its corrected-data refit once that refit is no
  worse, whatever the size of the gain.
- **2026-10-25, SOG: `NHL_SOG_COUNT_HGB_V1` promoted to production without
  route A's 4-week shadow.** Operator decision: a new model that beats
  production on held-out and live data becomes the baseline once tested.
  Evidence (NHL Backlog P2.33): out of sample 2026-01..04 (24,213 rows) paired
  log loss vs the formula -0.051 (95% interval -0.056 to -0.046), Brier better
  at all three lines; 2026 slates 10-08..10-24 (4,395 rows) -0.039 (-0.050 to
  -0.028). A5 and A6 hold: reproducible refit, frozen artifact with its own
  identity, one-step rollback (`NHL_SOG_SCORER=poisson_baseline`), and a live
  parity dry run on 10-24 (no invalid probabilities or ladder crossings; side
  flips vs the formula 77/26/7 of 548 at 1.5/2.5/3.5, mostly to UNDER).
  A1-A4 were not run. The formula and SHRUNK_180 continue as shadows; the
  weekly evaluation tracks them against production.

- **2026-11-01, Points: OFFSET+DEFENSE refit promoted without a shadow
  period.** Operator decision (2026-10-30, approved to freeze 2026-11-01):
  the star ceiling and the defensemen level were shown over the whole 2025
  season, so they are corrected rather than observed. Evidence (NHL Backlog
  P2.39): 2025 holdout (47,023 rows) paired log loss vs production x1000
  0.5 -3.9, 1.5 -3.0, 2.5 -1.2, all intervals excluding zero; 2026 two-sided
  lines 10-16..10-31 (4,057) -2.4 (interval reaches zero). A5 and A6 hold:
  two refits identical, frozen artifact with identity `37771281…`, one-step
  rollback to `fb701c67…`, live parity on 2026-11-01 (257 player-games, no
  invalid predictions or ladder crossings, side flips 11/1/0 at
  0.5/1.5/2.5). Known limitation: the defense flag is a level shift and
  under-predicts the few defensemen scoring 1.0+ points per game.
  **Rolled back 2026-11-01 (operator decision), before any daily scoring
  run used it.** A known limitation on a player segment should not go live:
  the defense input is one level shift for every defenseman, and 2025
  holdout defensemen at 1.0-1.2 points/game scored worse than production.
  Lesson for A4: apply the segment check to player tiers (stars,
  high-scoring defensemen, playmakers, low-usage defensemen) as well as
  line-and-side, and treat any tier worse than production as blocking.
- **2026-11-01, Points: goals + assists model promoted without a shadow
  period.** Operator decision ("Yes, freeze it", then "Yes, cut over"), after
  the P2.39 search for contributing data: modelling goals and assists
  separately with each player's own goal and assist rates was the one
  meaningful contributor. Evidence (NHL Backlog P2.39): 2025 holdout (47,023
  rows) paired log loss vs production x1000 0.5 -5.24, 1.5 -5.26, 2.5 -2.16,
  all intervals excluding zero; the A4 tier check (tiers with n>=200, low-usage
  forwards excluded by operator decision) has no tier-line worse than
  production. A5 and A6: two refits and the artifact identical, identity
  `8cda6061…`, one-step rollback to `fb701c67…`, live parity (10-31 replay
  inputs equal the freeze path to 1e-16; 11-01, 258 player-games, no invalid
  values, monotone ladders, side flips 14/0/0). No calibration layer.
- **2026-11-01, Saves: `NHL_SAVES_SHOTS_X_SAVE_RATE_V1` promoted without a
  shadow period.** Operator decision ("yes, cut over"). Production Phoenix V2
  predicted worse than a flat league mean on 2026 starters and was promoted
  before the season without adequate analysis (operator's note). Evidence
  (NHL Backlog P2.41): 2025 holdout (2,600 starters) negative binomial log
  loss 3.386 vs flat 3.445; 2026 graded starters and lines (5,252) line log
  loss 0.568 vs production raw 0.751 and published 1.115, better at every
  line; level with the market on 433 two-sided rows (+1.6 x1000, interval
  -29.6..+30.4). A5 and A6: two refits identical, frozen artifact with
  identity `14998530…`, one-step rollback to Phoenix V2, live parity on
  2026-11-01 (27 goalies, no invalid values, monotone ladders, live features
  equal to the freeze path on the 10-31 replay). No calibration layer.
