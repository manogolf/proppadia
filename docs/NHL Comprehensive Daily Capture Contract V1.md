# NHL comprehensive daily capture contract V1

## Canonical operator entry point

The canonical comprehensive command is:

```sh
./bin/python -m backend.nhl.cli daily --with-odds
```

`bin/nhl_ops.sh daily` is a wrapper for that module command. Git history
retains `backend/nhl/scripts/nhl_all.sh` as a removed predecessor. The reported
historical `backend/nhl/scripts/cli.py` path is absent from the current tree and
has no retained tracked Git object. Neither path is an independent current
implementation. There must be only one evolving daily graph.

Operational NHL dates use `America/Los_Angeles`; durable timestamps use UTC
and, where useful for review, their Pacific representation. The season is
identified by its single starting year, such as season `2026`.

Season derivation and authorization (`backend/nhl/game_phase.py`): a game's
season is the first four digits of its game ID; a date belongs to the season
starting that year from July onward, so January–June 2027 is season 2026
(`season_for_date`, `season_for_game_id`). Production lanes derive every
`season=<s>` path, season query, canonical-season gate and metadata value from
the slate date, and require it to be in `AUTHORIZED_SEASONS` (currently
`{2026}`). A date in any other season fails with
`NHL_SEASON_NOT_AUTHORIZED:<s>` instead of silently finding no artifacts.
Rolling over to a new season is a deliberate change: decide which models carry
over or requalify, record the new season's cross-market activation, and add the
season to `AUTHORIZED_SEASONS`. Frozen model artifacts and their training data
(for example `evaluation_season=2025` paths) stay pinned by design.

The comprehensive graph is:

1. database sanity;
2. prior-date official outcome acquisition, reconciliation, and certification;
3. current-date schedule acquisition and canonical-slate validation;
4. current-slate roster capture and player normalization;
5. full-league roster refresh;
6. prior-date log, shift, manpower, and feature finalization;
7. feature construction, prediction scoring, and prediction durability;
8. optional governed odds observation, only with `--with-odds`;
9. optional market attachment from that run-bound observation;
10. research refresh, archival, integrity checks, and final sanity counts.

## FINAL_PREGAME timing and game-level finalization review (2026-10-18)

Current observer behavior has two timing layers. AUTO phase selection for
mainline, SOG, Points, and Saves uses the earliest unstarted game's start time:
the lane selects `FINAL_PREGAME` only when that next game is 20–75 minutes
away (with lane-specific MIDDAY/no-phase behavior outside the window). Once a
phase is selected, prediction eligibility and final durable-write checks are
per game. Thus a later game's timing can open a FINAL_PREGAME poll after an
earlier game starts, while rows for the started game are excluded.

The immutable publication identity remains slate-and-phase scoped. SOG stops
if a run already exists for the phase. Points and Saves return the existing
canonical run idempotently, and competing phase runs fail closed. Mainline's
ordinary observer suppresses a repeated phase, while forced/refresh behavior
can create separate states. Direct reconciliation resolves exactly one
cross-market FINAL_PREGAME state and exactly one SOG FINAL_PREGAME run;
multiple states/runs are errors. Points may be absent and ungradeable, while
Saves absence is permitted only by prior-learning mode. Existing Points/Saves
packages retain the full canonical game spine and can declare a subset of
eligible and prediction games. REFRESH and MIDDAY mainline states do not
satisfy the direct cross-market FINAL_PREGAME source requirement.

This creates a staggered-slate coverage gap: if the one phase package is
published while some later game's required inputs are unavailable, a later
poll cannot append that game's predictions to the immutable phase package.
If the first designated window is missed and no card exists, a poll near a
later game's start can still create a partial card for games that remain
pregame; already-started games stay excluded. The designated 20–75 minute
interval is therefore an AUTO scheduling preference, while certified
prior-day history, valid date-bound roster/source evidence, immutable lineage,
and strict per-game prestart observation and durable-write timestamps are the
actual validity controls. Explicit phase requests currently bypass AUTO's
window choice but not per-game chronology validation.

## Per-game slate coverage and participation grading (2026-10-18/19)

Operator rule: use what was captured for the rest of the slate. One started
game or one game without inputs never fails the other games.

Multiple daily snapshots (2026-10-20). A slate may have up to four daily
runs, each a timestamped snapshot with its own roster capture, and every
snapshot is kept. Reconciliation accepts a resilient SOG package bound to any
roster capture verified for the slate, not only the listing run's, and records
that package's own roster as its source. A package whose certificate differs,
or whose roster matches no verified capture, still fails closed. The prior-day
schedule check accepts the importer's recorded hash, which covers the compact,
key-sorted JSON, as well as the exact file bytes.

Roster snapshots after a puck drop (2026-10-20, P2.24 A). A later daily
snapshot may be captured after some games have started. Observers and
reconciliation accept it (`require_strictly_prestart=False`) because they
judge pregame per game: observers predict only games not yet started, and
reconciliation checks each prediction row against its own game's start. The
snapshot keeps its `strictly_prestart` flag and timestamp. Reusing one roster
capture for a whole slate (`--reuse-roster-observation`, roster refresh) still
requires a capture taken before the first puck.

Schedule snapshots (2026-10-20, P2.24 F). Every schedule fetch is retained,
create-only, beside the current files in the existing `slates/<date>/` folder
as `raw_schedule_response.fetch=<timestamp>.json` and
`slate_health.fetch=<timestamp>.json` (no new directory, per the operator). A successful fetch also
updates the current `slates/<date>/` files. A failed or partial fetch is
kept only in its snapshot, and the importer still exits with an error, so it
never replaces a good current schedule that the next morning's prior-day
check depends on.

Per-row pregame and snapshot provenance in resilient grading (2026-10-20,
P2.24 G/H/I):
- Prop and SOG packages drop only the rows whose own game had started at
  prediction or durable publication, and record the count
  (`post_start_rows_excluded`). One late row no longer fails a package or
  aborts the slate. Unknown games or timestamps still fail closed.
- SOG packages listed by a daily run keep the observer's own CAPTURED
  status and durable publication time. If the listing run linked a later
  no-op status, the CAPTURED status is found in
  `sog_prediction_only/status/<date>/` by exact `run_dir`.
- Rows from the daily path and the orchestration path hash identically, so
  the same package found both ways is not a conflict.
- Points/Saves child and source roster checks accept any roster snapshot
  verified for the slate, not only the orchestration parent's.

Resilient cross-market restatement (2026-10-20). Packages sealed before
per-game resilient grading may hold no cross-market grades even though a
pregame refresh captured some games. `backend/nhl/scripts/restate_nhl_resilient_cross_market.py
--date <slate>` re-runs the resilient grader read-only. It writes only
`graded_resilient_moneyline_production_champion.csv`,
`graded_resilient_moneyline_shadow.csv` and `graded_resilient_puck_line.csv`
to a create-only `learning_restatements/<slate>/restatement=<id>`
(contract `NHL_RESILIENT_CROSS_MARKET_RESTATEMENT_V1`), bound to the package
manifest. `reconciliation_grades.restated_grade_path` resolves those files.
Applied to 2026-10-17: 4 games, Moneyline production, shadow and Puck Line.
`export_nhl_all_candidate_evaluation.py` reads these resilient files only for
games that the original `graded_moneyline.csv` or `graded_puck_line.csv`
does not grade. Where both exist, the original grade is kept, so no game is
counted twice.

Scheduled per-game closing odds (2026-10-20). For closing-line value,
`backend/nhl/scripts/run_nhl_closing_prop_odds.py`
(LaunchAgent `com.proppadia.nhl.closing-prop-odds`, every minute;
tracked in `backend/nhl/launchagents/`) captures player-prop odds once per
game, 13-10 minutes before that game's own scheduled start. The first attempt
lands about 13 minutes before puck, which leaves room for retries before the
10-minute mark (changed from 30-10 on 2026-10-20, when the 5-minute cadence
put captures about 26.6 minutes out):
- The markets, alternate lines, regions and books are the same as the daily
  run's (`daily_capture.capture_odds_observation`).
- Snapshots use phase `CLOSING` in the existing
  `odds_observations/season=<s>/slate_date=<ET date>/observation=*` layout.
  Each game has its own claim (`phase=CLOSING.game=<id>.claim.json`), and no
  compatibility files are written.
- It never requests inside 10 minutes of a start or after it.
- Unbound or failed attempts are retried in the window, up to 3 attempts
  per game; discovery is free, and only a bound event is paid (24 credits; 21
  before `totals` was added on 2026-11-01).
- Every decision is appended to `closing_capture_log.jsonl` in the day
  folder. Binding failures also go to the LaunchAgent stderr log. A game
  that leaves its window uncaptured is logged as
  `MISSED_NO_CLOSING_CAPTURE`.
- Readers that take a day's latest snapshot or pool all snapshots skip
  side captures, CLOSING and EARLY_TRIAL
  (`daily_capture.is_side_capture_observation`): the 8rain export and the
  monthly SOG/BetOnline quote pool. The all-candidate research export reads
  only EARLY and FINAL_PREGAME snapshots.
- Verification: `report_nhl_closing_odds.py --date <d>` lists, per game, the
  minutes between the closing snapshot and puck drop.

Scheduled daily runs (operator-approved 2026-11-03, NHL Backlog P2.33):
- `com.proppadia.nhl.morning-orchestration` runs at 04:30 local (05:30 from
  2026-11-03 to 2026-11-06, 07:30 before that). The operator's repeating `pmset`
  wake is 04:28 so the Mac is awake for it.
- `com.proppadia.nhl.scheduled-daily` (`backend/nhl/scripts/run_nhl_scheduled_daily.py`,
  under `caffeinate -i`) runs at 05:45, 08:30 and 11:30 local: the projected
  lineups capture (step 00, below), then `daily --with-odds`
  (phase EARLY), then the mainline cross-market capture (AUTO for the slate's
  first package, else REFRESH), then `run_nhl_8rain_export.py --latest-refresh`.
  A daily run that is not READY stops before the export; a failed game-line
  capture still exports (recorded as `cross_market_warning`). It skips while a
  `daily` (manual or the morning prep's own) or another scheduled run is
  active, and otherwise waits up to 20 minutes for a running morning prep
  (launchd runs missed jobs together on wake; it does not wake a sleeping
  Mac). Because the active-daily check comes first, a prep still in its
  `daily` at 05:45 makes that run skip (2026-11-06; NHL Backlog P2.33). Step logs and `summary.json`
  (`upload_csv`) under `artifacts/operational/nhl/scheduled_daily/<date>/<run>/`.
  Step 04 (operator chose automatic upload 2026-12-04, NHL Backlog P2.117) then
  publishes the slate's newest export file to the station's P3 NHL model (ID 588)
  with `backend/nhl/scripts/upload_nhl_8rain_station.py`: a dry run first, then a
  strict upload (never `allowPartial`), so any rejected row leaves the station's
  predictions as they were. Each upload replaces the whole set, so only the
  complete newest file is sent; an older file is refused, and retries (429, 5xx,
  network; 30 s, 2 min, 5 min) stop if a newer file appears. 4xx is never
  retried. A failed upload warns (`station_upload_warning`) and the run stays
  READY. Answers go to `8rain_uploads/<date>/station_uploads.jsonl`. The token is
  `8rain_Station_API_TOKEN` in `backend/.env`, sent only in the Authorization
  header and never logged. `--check` runs the dry run only. Manual runs are
  unchanged and still allowed; a manually exported file is not uploaded unless
  the script is run.
- Install or roll back with `bin/nhl_install_schedule.sh [--rollback]`
  (templates in `backend/nhl/launchagents/`).
- `com.proppadia.nhl.mainline-cross-market-shadow` (every 15 minutes) runs
  under `caffeinate -i` (from 2026-11-10). It starts the prior-day
  reconciliation when none exists, including during a brief overnight wake;
  without `caffeinate` the Mac slept mid-run and the reconciliation lock
  stayed held, so the 04:30 and 05:45 runs failed with
  `NHL_POSTGAME_RECONCILIATION_ALREADY_RUNNING`. The roster refresh
  (`refresh_players_and_roster_today.py`) connects with TCP keepalives, so a
  dropped database connection fails in about 1.5 minutes instead of hanging.
- Step 00, `00_projected_lineups_trial` (2026-11-06 to 2026-12-31, NHL
  Backlog P2.47; operator-approved trial): runs
  `backend/nhl/scripts/collect_nhl_projected_lineups.py --slate-date <d>`
  first, before the daily run, so that run's input watch reads this run's
  lineups (from 2026-11-13; before that it ran fourth, after the export, as
  `04_projected_lineups_trial`, and the watch read the previous run's
  capture). At 05:45 the slate's names file may not exist yet: the page is
  still saved, the summary shows `NO_SLATE` and unmatched rows, and readers
  re-parse `page.html` and match names themselves. Non-blocking: a failure is recorded as
  `lineups_trial_warning` and the run stays READY. After the trial end date
  the collector prints `SKIPPED_TRIAL_ENDED` and writes nothing.

- Step 5, `05_points_per_minute_shadow` (from 2026-11-06, NHL Backlog P2.46;
  operator-approved shadow): runs
  `backend/nhl/scripts/run_nhl_points_per_minute_shadow.py --slate-date <d>`.
  Non-blocking: a failure is `points_per_minute_shadow_warning` and the run
  stays READY.

Points candidate shadows (2026-11-16, P2.58; operator "proceed with building points shadows"). Arms
frozen under `artifacts/analysis/nhl/points_candidate_shadows_2026-11-16/arm=<name>/` (contract +
goals/assists artifact; production recipe and hyperparameters; no calibration):
`TOTALS_PPU_2S` (2023-24 + 2024-25, identity `05c0e3db…`) and `TOTALS_PPU_3S` (2023-24..2025-26,
`f41755c5…`). Inputs beyond production, built by `backend/nhl/points_candidate_shadows.py` from the
capture's own files: PP unit (`pp1_last_game`, `pp1_share_last5`, `pp_rank_last_game`; per team-game
the top five by PP minutes with PP time, ties by player_id; previous-season tail from
`prior_season_pp_units.csv`) and game lines (`team_implied_goals`, `game_total`, `team_win_p` from the
latest non-CLOSING odds observation by 06:30 PT on the slate date, else the day's first one). Live
parity (2026-11-15 post-correction capture, 180 player-games): every input equal. Step
`06_points_candidate_shadows` scores every capture once per arm (non-blocking; output
`artifacts/operational/nhl/points_candidate_shadows/.../arm=<name>/`); captures before the PP TOI
correction are not scored (first slate 2026-11-16). Grader:
`scripts/grade_nhl_points_candidate_shadows.py` (each arm graded on the player-games it scored, production and the market on
the same rows). Production is unchanged; promotion follows route A.
Third arm `TOTALS_PPU_3S_MRL` (2026-12-02, P2.96; operator "Yes, shadow it"; identity `d4b46203…`): `TOTALS_PPU_3S` + memory, role
and lineup (`backend/nhl/points_mem_role_lineup.py`): SOG's memory and role and shift-chart lineup inputs, built by the SOG candidate
shadow's path for the same daily run (database research login, read-only; lineup cache), points per 60 decayed (half-lives 10/30/80)
and the previous game's linemates' points per 60, from the arm's frozen 2023-25 points history (`points_history_2023_2025.csv.gz`),
this season's official outcomes in the reconciliation packages and the capture's skater logs. Training 2023-24..2025-26 (140,461
rows; SOG memory and lineup start in 2024-25, so 2023-24 rows carry them as zero, as in the research). Live parity (2026-11-30, 180
player-games): points memory, SOG memory, linemate stability, ice-time rank and attempt share equal; linemates' rates 92-93%;
opponent defence differs (live uses tonight's list). A failure is recorded in the summary (`mrl`) and never holds up the other arms.
First slate 2026-12-02.
Fourth arm `TOTALS_PPU_3S_MRL_B23` (2026-12-03, P2.107 follow-up; operator "Refit the shadow on Backfill 2023"; identity
`7d2e45f5…`): `TOTALS_PPU_3S_MRL` refitted with its 2023-24 training rows' MRL inputs from the P2.105 backfill build
(`research_nhl_points_mem_role_lineup.frames_pre2023` / `mrl_inputs_pre2023`, seasons 2016-17..2023-24), so 2023-24 carries real
SOG memory and lineup inputs (training coverage 99%, was 66%). Same features, hyperparameters, live inputs, shared points history file
and live parity as `TOTALS_PPU_3S_MRL`, which keeps running unchanged with its own record. First slate 2026-12-03 (both pregame
captures scored before puck drop).
Fifth arm `PROD_MRL_LONG` (2026-12-03, P2.105/P2.106/P2.108; operator "regardless of missing bar add the missing seasons", all
2016-17 to 2025-26; identity `a02b2ee4…`): the research long fit, production inputs + MRL (no PP-unit or game-line inputs), trained
on every regular season 2016-17..2025-26 (440,837 rows; 2016-17..2023-24 from the P2.105 backfill with 2015-16 as warm-up,
2024-25 on from the research build; MRL coverage 97.6%+). Same live MRL inputs, shared points history and parity as
`TOTALS_PPU_3S_MRL`. First slate 2026-12-03 (both pregame captures scored before puck drop).
Derived arm `MATCHUP_SEASON` (2026-12-08; operator "Yes, add the shadow"; `backend/nhl/points_matchup_shadow.py`, research
`scripts/research_nhl_points_matchup.py`): no fitted artifact. After the frozen arms, each capture's production predictions
(`TOTALS_PPU_3S_MRL`) are multiplied by F ** (beta - 0.37): F = the opponent's goals allowed per game this regular season before
the slate, blended with 40 games of its 2025-26 rate, over the mean of all teams; beta = this season's player-game bend (Poisson,
regular-season games before the slate, baseline season-to-date points per game blended with 20 games of last season) shrunk to
0.21 with spread 0.27; 0.37 = production's own bend. Sources: postgame reconciliations (`canonical_skater_outcomes.csv`) and the
restored 2023-25 outcomes; read only. Output `arm=MATCHUP_SEASON/` (predictions + summary with beta used, beta this season and
its SE, rows, factor range). 2026-11-16..12-08 scored retrospectively 2026-12-08 from data before each slate; live from 12-09.
The grader includes it (`arm_names()`).
Points production from 2026-12-10 (operator, "override the 12-13 review and send the arm into production";
`PRODUCTION_DERIVED = "MATCHUP_SEASON"` in `points_candidate_shadows.py`): inside the daily run, after `TOTALS_PPU_3S_MRL` scores
the capture, MATCHUP_SEASON scores it with `"role": "PRODUCTION"` and its probabilities are `points_predictions.csv`. Identity
`bd6ebcef…` (`production_model_identity`: MRL's `d4b46203…` hashed with the arm name and constants); the receipt's
`production_model` names `arm`, `base_arm` and `derived` (beta used, season rows). If the step cannot score, the slate keeps
MRL (`derived.status = FALLBACK_TO_BASE_ARM`). `production_source` (site publisher, and from 2026-12-10 the input watch's
Points model figures via `input_watch.points_predictions`) reads the derived output first, then MRL. Before that fix the watch
read the capture's own model (2f0824cf) for Points from 2026-12-06 on.
Rollback: `PRODUCTION_DERIVED = None` (production returns to MRL alone). MRL and 2f0824cf stay graded as shadows.
Derived arms `TGS_COMBINED` and `TGS_COMBINED_A025` (2026-12-11; operator "setup combined shadow for 0.5, 1.5";
`backend/nhl/points_team_goal_share.py`; research `scripts/research_nhl_points_team_goal_share.py` and
`research_nhl_points_per_line.py`; NHL Backlog P2.122). TGS = expected team goals (league rate this season before the slate
plus 300 team-games of last season, x team offense x opponent defense with 30 games of last season's ratios, x home / away)
x the player's points per team goal (decayed, half-life 30 games, 0.8 carried over a season break, shrunk by 64 team goals to
his role: position x TOI band x PP TOI band, earlier seasons only; x (TOI last 3 / usual TOI)^0.5). Combined: MATCHUP_SEASON
splits each team-game's points, TGS sets the team total: H x r x (T / (H x r))^alpha, sums over the skaters who played the
team's previous game (pregame lineup guess), r = slate ratio. `TGS_COMBINED` alpha 1 is read at Points 0.5;
`TGS_COMBINED_A025` alpha 0.25 at 1.5; Points 2.5 stays with production MATCHUP_SEASON. Both write all lines and are graded by
`grade_nhl_points_candidate_shadows.py` (`arm_names()`). Scored by the runner after MATCHUP_SEASON on every capture from slate
2026-11-16 (11-16..12-11 scored 2026-12-11 from each capture's stored inputs; re-scored the same day after the PP TOI fix,
first outputs kept in `tmp/tgs_shadow_before_ppfix/`). Inputs strictly before the slate: restored 2023-25 outcomes with PP TOI
from the official powerplay report (the restored file's own PP column is the pre-correction value, about 0.3 min a game;
settings retuned on 2024-25 after the fix, were half-life 60 and 32 team goals), postgame reconciliations, the capture's skater logs and slate, roster observations up to the slate. Output
`arm=TGS_COMBINED/`, `arm=TGS_COMBINED_A025/` (predictions with TGS and MATCHUP_SEASON beside, summary with alpha, line read,
slate and team TGS / MATCHUP ratios). Shadow only.

SOG candidate shadows (2026-11-20, P2.60; operator "SOG PP-unit shadow"). Arms frozen under
`artifacts/analysis/nhl/sog_candidate_shadows_2026-11-20/arm=<name>/` (contract + HGB Poisson artifact;
V2's recipe, hyperparameters and own training frame, 2024-25 + 2025-26; no calibration):
`SOG_PPU` (V2 inputs + PP unit, identity `162db2c0…`) and `SOG_TOT_PPU` (V2 inputs + game lines + PP
unit, `52d72ce8…`). The freeze requires V2's training-frame hash and an exact refit of V2 on that frame,
so the arms differ from V2 only by the added inputs. Inputs, built by `backend/nhl/sog_candidate_shadows.py`:
V2's features from the run's `sog_hgb_features.csv`, and the PP unit and game lines exactly as the Points
candidate shadows build them, from the same run's Points capture (team from `is_home`). Player-games V2
cannot score keep production's formula fallback. Live parity (2026-11-15 post-correction run, 180
player-games): every input equal. Step `07_sog_candidate_shadows` (after step 06) scores each daily run once
per arm (non-blocking, `sog_candidate_shadows_warning`; output
`artifacts/operational/nhl/sog_candidate_shadows/season=<s>/slate_date=<d>/run_id=<r>/arm=<name>/`); first
slate 2026-11-16 (11-16..11-19 scored retrospectively from the runs' own files on 2026-11-20). Grader:
`scripts/grade_nhl_sog_candidate_shadows.py --start --end` (last run before first puck drop; log loss vs V2 at
1.5 / 2.5 / 3.5 and on two-sided lines beside the market). Arms are local (ignored artifacts); the freeze
script rebuilds them deterministically. Production is unchanged; promotion follows route A.
Third arm `SOG_CARD_TOT` (RETIRED after slate 2026-12-01, operator "Yes, retire it": the training card's line number was ranked by
first-period ice time, not known before puck drop, P2.74; not scored or required for grading after that, earlier slates stay graded,
files kept) (2026-11-24, P2.44; operator "Build candidate anyway"; identity `c57eed4e…`): V2
inputs + game lines + tonight's lineup card (`pp1_start`, `unit_no_start`, `mate_sog60_start`). Trained on
the same V2 frame with the starting lineup from shift charts
(`artifacts/analysis/nhl/sog_deployment_input_2026-11-24/starting_lines_2023_2026.pkl`, built by
`scripts/build_nhl_starting_lineups_history.py`: first-period 5v5 lines, first 60 PP seconds; card coverage
97%). Live, the card comes from the latest Daily Faceoff capture at or before the run (PP1 member 0/1 for a
projected team, line or pair number, mean `sog60_20` of the unit's other members from the run's V2 inputs);
a run with no Daily Faceoff capture before it is not scored for this arm (`WAITING_FOR_LINEUP`). First slate
2026-11-23 (11-23 and 11-24 scored retrospectively the same day). The grader scores each arm on the slates it
ran (`ARM_FIRST_SLATE`), against V2 on the same player-games. Training (actual starting lineup) and live
(projection) differ by design; how much of the research gain survives is what the shadow measures.
Fourth arm `SOG_MEM_ROLE` (2026-12-01, P2.74; operator "Yes, shadow it"; identity `fcbc2e25…`): V2 inputs + the player's longer
shot and minutes memory (decayed, half-lives 10/30/80 games) and recent role (`backend/nhl/sog_memory_role.py`), from this run's
skater logs and the 2023-24..2025-26 history frozen beside its contract (`skater_history_2023_2025.csv.gz`, ignored artifact,
rebuilt by the freeze). Live parity (2026-11-30, 180 player-games): all 14 inputs equal. 11-16..12-01 runs were scored
retrospectively on 2026-12-01; prospective from 2026-12-02. If the history or log columns are missing this arm alone is not scored
(the grader needs every arm in a run, so such a run is then skipped by the grader for all arms: check `roi.csv` slates). The
grader also writes `roi.csv` (SOG 1.5/2.5, 1 pm PT best price, all books and the four, EV bands from -10%; before fees).
It also writes `stint.csv` (P2.76 paper rules, from slate 2026-12-02): SOG 2.5 at the same price by 2025-26 NHL games
(0, 1-50, 51+) and side; rule A backs the 1-50 group's Unders, rule B skips its Overs; earlier slates are labelled `seen`.
Fifth arm `SOG_MR_LINEUP` (2026-12-02, P2.82; operator "Yes, shadow it"; identity `54c3ae89…`): V2 inputs + `SOG_MEM_ROLE`'s memory
and role + lineup inputs (`backend/nhl/sog_lineup_inputs.py`: previous game's two linemates and their SOG per 60, how many are on
tonight's list, linemate stability, ice-time rank, share of on-ice attempts, tonight's opponent top-pair and depth defence attempts
against per 60). Each run rebuilds the inputs from the database (research login, read-only) and a per-game cache
(`artifacts/operational/nhl/sog_candidate_shadows/lineup_cache/`, ignored; written by the freeze, extended each run from
`nhl.shiftcharts_shifts` and the official play-by-play, fetched from the public NHL feed when missing). A failure is recorded in the
run's meta and never holds up other arms. Live parity (2026-11-30, 180 player-games): stability, ice-time rank and attempt share
equal; linemate rate and presence 93% equal; opponent defence differs (mean 0.9 attempts per 60, about a third of one SD) because
live uses tonight's candidate list and training who dressed. First slate 2026-12-02.
Derived arm `MATCHUP_SOG` (2026-12-09; operator "add the shadow"; `backend/nhl/sog_matchup_shadow.py`, research
`research_nhl_sog_matchup_bend.py`, NHL Backlog P2.116 "SOG matchup bend"): V2's expected SOG from the run's `sog_hgb_features.csv`
times F^(b - 0.43), F = the opponent's shots allowed per game this season (postgame reconciliations, `official_sog`, strictly before
the slate) blended with 40 games of its 2025-26 rate, over that day's mean; b = this season's Poisson bend of SOG on F (baseline =
season-to-date SOG per game + 20 games of last season), shrunk to 0.82 (SD 0.05); 0.43 is V2's own bend. Opponent only. No fitted
artifact; scored by the same runner after the frozen arms on every run from slate 2026-11-16 (11-16..12-08 scored on 2026-12-09
from those runs' stored files), graded by `grade_nhl_sog_candidate_shadows.py` beside them; not in the retrospective record.
Output `arm=MATCHUP_SOG/` (frozen arms' columns + `opp_id`, `opp_factor`; summary with the bend used). Production SOG from 2026-12-13 (see "Production SOG is MATCHUP_SOG on V2"); this lane keeps running.
Variant `MATCHUP_SOG_E50` (2026-12-11, operator "yes add it"; NHL Backlog P2.52 opponent bend test): the same arm with a
fixed extra bend of 0.5 (V2 x F^0.5) instead of b - 0.43; scored by the same runner on every run from slate 2026-11-16 (11-16..12-11
scored on 2026-12-11 from stored files), graded beside MATCHUP_SOG; output `arm=MATCHUP_SOG_E50/`, summary `extra_bend`. Shadow only.

Sixth arm `SOG_MR_LINEUP_OUT` (2026-12-02, P2.89; operator "Yes, shadow it"; identity `785e0e0f…`): `SOG_MR_LINEUP`'s inputs + top
teammate out (`backend/nhl/sog_teammate_out.py`: players in the team's previous game this season who are missing tonight, rated by
SOG per game over their last 10 games; `out_top3`, `out_sog`, `out_share`). Training uses who actually sat; live counts a
previous-game player as missing when he is not in the run's candidate rows or is on the input watch's lineup-out list (NHL.com
injured or scratched, Daily Faceoff out), so a late scratch both sources miss is not seen. A failure is recorded in the run's meta
(`teammate_out`) and never holds up other arms. Retrospective record (operator 2026-12-02, "Yes, backfill"; P2.92): `run_nhl_sog_candidate_shadows.py
--retrospective` scores every arm not retired on every daily run with V2 feature columns (from slate 2026-10-25) into
`artifacts/operational/nhl/sog_candidate_shadows_retrospective/` (ignored), with V2 rescored on each run's features as the production
column (runs before 2026-11-15 carry V1's); `grade_nhl_sog_candidate_shadows.py --retrospective` writes
`sog_candidate_shadow_grades/retrospective_<start>_<end>/`. The live record and its grades are unchanged; the retrospective is labelled
as such because the arms were chosen after seeing those slates. Live parity (2026-11-30, 180 player-games): out_top3 equal; out_sog and out_share 90% equal (the live
path sees only listed absences). First slate 2026-12-02.

Points per-minute shadow (2026-11-06, P2.46; RETIRED 2026-11-16 by operator decision: frozen on pre-correction PP TOI and superseded; step 05 removed from the scheduled run, captures and grades kept). `backend/nhl/points_per_minute_shadow.py`
scores every Points capture of the slate once (captures already scored are
skipped; captures without the 2026-11-01 component rates are skipped). Model:
the production goals + assists recipe on the production inputs plus
`own_rate_toi`, `goal_rate_toi` and `assist_rate_toi` = (last season's +
this season's points, goals or assists + 30 x last season's league rate per
game) / (last season's + this season's minutes + 30 x last season's league
minutes per game) x TOI over the last 10 games. Counts and minutes are strict
prior, from the capture's own official outcomes and skater logs; last
season's totals and league rates from the production Points contract; last
season's minutes from `artifacts/operational/nhl/input_watch/prior_season_usage.csv`
(estimated as games x this season's TOI when missing). Frozen by
`backend/nhl/scripts/freeze_nhl_points_per_minute_shadow.py` (from candidate
PER_MINUTE_ADD of `research_nhl_points_role_change_tests.py`; rerun both to
regenerate) under
`artifacts/analysis/nhl/points_hgb_pp_corrected_refit/per_minute_shadow_2026-11-06/`
(artifact hash in `shadow_contract.json`, checked before scoring), with a
live-path parity check on the 2026-10-16..31 captures (goal and assist rates
within 1e-4; the points rate differs by up to 0.08% because training used a
research cache whose 2025-26 totals miss late games). Output:
`artifacts/operational/nhl/points_per_minute_shadows/season=<s>/slate_date=<d>/run_id=<r>/phase=<p>/captured_at=<t>/`
(`predictions.csv`, `summary.json`). Nothing reads it except
`backend/nhl/scripts/grade_nhl_points_per_minute_shadow.py --start --end`
(last capture before first puck drop; production, shadow and the market's
median no-vig P(Over) on two-sided lines; log loss overall and on role-change
players; output under `tmp/`). Production is unchanged; any promotion goes
through the promotion rules and operator approval.

NHL.com projected lineups trial (2026-11-06 to 2026-12-31, extended 2026-12-01 from 11-30 and before that from
2026-11-13 by the operator; P2.47). Source: the NHL.com
article "Projected lineups, starting goalies for today"
(`https://www.nhl.com/news/nhl-lineup-projections-2026-27-season`), written
by NHL.com staff and team correspondents; there is no API (article text, no
player IDs). The operator reviewed the site terms (2026-11-06). One page
request per scheduled run, ordinary retry (3 attempts with backoff). Parsing
follows the article layout: "AWAY (record) at HOME (record)" starts a game
("at" in any case, or "vs." for a neutral-site game, listed team first as
away), a weekday heading ("SATURDAY") marks later games, "<Team> projected lineup"
starts a team, three names joined by " -- " are a forward line (F1-F4), two
a defense pair (D1-D3) (the joiner may lack spaces or be an en or em dash
with spaces; with three forward lines and four pairs, an 11-forward
lineup, the first pair is forward line F4; both 2026-11-13), the next single names the goalies (G1 is the
probable starter), then "Scratched:", "Injured:" and "Suspended:" (labels
and wrapped lists joined; an empty label never takes "Status report" as its
body), and "Status report" ends the game. Of the single names, the last two
are G1 and G2 and any before them are `EXTRA` (an extra skater listed alone:
Luke Schenn ahead of Vancouver's goalies, 2026-11-13); any "Label:" line ends
the goalies, so a suspended player after them is not read as one (fixed
2026-11-13; before then the first two single names were G1 and G2, which
named an extra defenseman as the starter for TBL, NJD, FLA and VAN on some
days). A weekday heading or a
status report closes the current game, so teams under a header the parser
cannot read are dropped, never filed under the previous game (fixed
2026-11-12; captures saved before then keep their original `lineups.csv`,
and readers re-parse `page.html` with the current parser). Names match the slate's
`backend/nhl/exports/daily/names/names_<d>.csv` within the team: full name,
then a unique last name, then a unique last-name prefix of 4+ letters
(`LAST_NAME_PREFIX`, for typos), then a unique player with the same first
name whose last name is 1-2 letters off a 5+ letter listed last name
(`NEAR_SPELLING`, from 2026-11-17, for typos such as "David Pastrnl");
anything else is `UNMATCHED`, never guessed. Two players on one team with the same name
(VAN's Elias Pettersson, center 8480012 and defenseman 8483678) are told apart only by position
(the row's unit F/D/G against this season's graded-SOG positions, `NAME_AND_POSITION`), else
`AMBIGUOUS_NAME` with no ID (from 2026-11-22; before then the last listed player won, so both
were matched to the defenseman in saved `lineups.csv` files). The input watch re-matches
saved rows with the current rules. Output per run:
`artifacts/operational/nhl/projected_lineups/season=<s>/slate_date=<d>/observation=<utc>/`
(`page.html`, `lineups.csv`, `observation_summary.json` with the article's
`dateModified`, slate games vs games with lineups, lineup players matched,
and unmatched names; status `COMPLETE`, `PARTIAL`, `NO_LINEUPS_PARSED` or
`NO_SLATE`). Read-only; no model reads it during the trial (the input watch reads it, watch-only).

Lineup-watch additions (operator 2026-11-21, chose all four; P2.47 trial, watch-only):
- Status reports: each game's "Status report" paragraph (the text after the heading until the
  next game, weekday or team heading) is saved per capture as `status_reports.csv` (`day`,
  `away`, `home`, `text`; captures before 2026-11-21 are read by re-parsing `page.html`).
  `tag_status` splits it into sentences ("...", "…" or a period before a capital) and tags each by
  fixed phrase rules, no interpretation: `OUT`, `RETURNS`, `ROSTER_MOVE`, `STARTS_IN_GOAL`,
  `GAME_TIME_DECISION`, `LINES`, and injury length `DAY_TO_DAY`, `WEEK_TO_WEEK`,
  `INJURED_RESERVE`, `NONCONTACT`, `TIMELINE` (a number of games, days, weeks or months,
  re-evaluated, rest of the season). Players are matched within the game's two teams by full
  name or whole-word last name (curly apostrophes normalized). A sentence naming two players gets
  both (e.g. "X will replace Y" tags both `RETURNS`): read the sentence before acting.
  From 2026-12-12 negated returns ("not expected to return", "will not return", "not ready to return") and "unlikely to
  play" tag `OUT`, and "not sure whether X will play" no longer tags `RETURNS`.
- Injury type and length: the injured list's parenthesis note (mostly "undisclosed") stays in
  `lineups.csv`; length comes from the status-report tags above.
- Line changes: tonight's projected line or pair per player against the team's previous game
  (the newest capture covering the team's most recent earlier slate within 10 days), keyed by
  normalized name with a matched player ID bridging spelling changes: `UP`/`DOWN` (line number),
  `POSITION` (F to D or back), `IN` (dressed tonight, not in the previous lines or pairs), `OUT`.
- Later capture: `backend/nhl/scripts/run_nhl_late_lineup_watch.py`
  (`com.proppadia.nhl.late-lineup-watch`, 14:30 local, installed by `bin/nhl_install_schedule.sh`)
  collects the article again and re-renders the input watch from the day's newest scheduled run
  (its predictions, Points capture and odds; no odds or provider requests besides the page). Its
  watch is filed `run_id=<scheduled run>__late_lineup_<utc>` and is left out of removal and
  hot-streak grading (games may have started).
The watch adds JSON key `news` (`line_changes`, `games` with tagged `sentences`) and a report
section "Lineup news"; Highlights list line moves for players with a market tonight (largest
move first) and the status tags (players with a market first). The JSON key `news.lineup_out` (2026-11-30, P2.71)
lists players out (NHL.com injured; Daily Faceoff injured reserve or out) or doubtful (NHL.com scratched; Daily
Faceoff day to day), unless NHL.com has them on a line or pair.
`news.dailyfaceoff` (2026-12-02; operator: "Add daily face-off lineup to the watch"): for each team whose newest Daily
Faceoff capture of the slate carries a report (`source_kind` REPORT: beat writer, team or Daily Faceoff's projection), each
player's line or pair and PP unit tonight against the newest capture of that team's previous slate (within 10 days; labelled
"Last game": its last-game page or its pregame lines going into that game). `pp_change` UP/DOWN (none < PP2 < PP1), line change
as for NHL.com. Teams still showing last game's lines are listed as `not_updated`. Report subsection "Daily Faceoff lines vs
last game" inside "Lineup news"; Highlights list PP moves for players with a market tonight. Watch-only; the late lineup watch
re-collects Daily Faceoff, so its re-render carries the newest reports.

Daily Faceoff line-combinations trial (operator 2026-11-22: "add daily faceoff trial"; slates
2026-11-22 to 2026-12-31; P2.64; collection only). Why: the NHL.com article has no power-play
units, and research put the night's power-play deployment and linemates behind most of the
Points 0.5 gap to the market. Source: each slate team's Daily Faceoff page
(`https://www.dailyfaceoff.com/teams/<slug>/line-combinations`; robots.txt allows `/teams/`; no
terms page was found, the usual address returns 404). Each page embeds its data as JSON
(`__NEXT_DATA__` -> `props.pageProps.combinations`): players with group `f1`-`f4`, `d1`-`d3`,
`g` (listed order: `G1` first), `pp1`/`pp2`, `pk1`/`pk2` and `ir` (with `injuryStatus` and
`gameTimeDecision`), plus `sourceName`, `source` and `updatedAt`. `source_kind` is `LAST_GAME`
when `sourceName` starts "Last Game" (the page repeats the previous game's deployment, which the
shift charts already give) and `REPORT` otherwise. Only slate teams are requested (all 32 without
a names file), one second apart, ordinary retry (3 attempts with backoff); names match through the
NHL.com trial's matcher; a player's position is carried from his line or pair row to his PP, PK
and injured rows (those carry slot codes), and a still-ambiguous same-name row takes the one
teammate of that name not matched to a different Daily Faceoff player (`NAME_BY_ELIMINATION`). Runs as step `00b_dailyfaceoff_lineups_trial` of each scheduled run
(after step 00, non-blocking: a failure is `dailyfaceoff_trial_warning` in the run summary) and
in the late lineup watch. Output:
`artifacts/operational/nhl/projected_lineups/dailyfaceoff/season=<s>/slate_date=<d>/observation=<utc>/`
(`combinations.json` raw per team, `lineups.csv` one row per player and unit,
`observation_summary.json` with teams requested and fetched, failures, teams with PP units,
`source_kind` and `updatedAt` per team, matched and unmatched names; status `COMPLETE`, `PARTIAL`
or `FAILED`). Read-only; no model and no watch reads it during the trial. Evaluation: against the
actual power-play units and lines from the next day's shift charts
(`tmp/points_lines_hist/build_actual_lines.py` method), by `source_kind`, and against the
previous game's deployment.

Novig books trial (operator 2026-11-22: "Yes, start capturing"; slates 2026-11-22 to 2026-12-31;
P2.65; collection only). Question: does the side Novig money leans to (the larger resting stack,
or the side takers buy) win more often than its price says? Public data, no API key, all at
`https://api.novig.com` and `https://data.novig.com`:
- Market list `GET /v3/public/catalog/markets?league=NHL&limit=5000` (paged by `next`): every open
  NHL market with `description` (player and line), `marketType`, `strike`, `eventId`, outcomes
  with best bid and qty, last price, volume and open interest. Saved raw each run
  (`markets.json.gz`); it is the only map from a `marketId` to player and line for the trade files
  (in-play and settled markets leave the list). Events: `/v3/public/catalog/events?league=NHL`.
- Order books `GET /v3/public/catalog/markets/{id}/book?depth=20` for the slate's events (start
  06:00 to 06:00 Eastern) and market types SHOTS_ON_GOAL, POINTS, SAVES, MONEY, TOTAL, SPREAD,
  0.25 s apart: one row per resting order (`books.csv.gz`: market, outcome, level, price as a
  probability, qty in contracts; a winning contract pays 1 cent, so qty 35000 = $350 payout).
  Resting orders under an outcome are offers to take that outcome, posted by makers holding the
  other side.
- Daily trades `/reporting/trade-data/<date>/trades.csv` (every executed trade, a TAKER row and a
  MAKER row per side; published about 5 a.m. Eastern the next day; about 200 MB a day): streamed and
  filtered to NHL single-outcome rows (`trades/date=<d>/nhl_trades.csv.gz`), raw not kept; days
  from 2026-11-22 (the first market-list capture), at most 3 per run. Earlier days need the
  history endpoint, which requires a Novig API key (not set up).
Ordinary retry (3 attempts; a 429 waits for its Retry-After). Runs as the last step of each
scheduled run (`08_novig_books_trial`, non-blocking: a failure is `novig_trial_warning`; it still
runs when the daily or the 8rain export stops the run, e.g. a no-game day, since trade files and
paper-maker grading need no slate) and in
the late lineup watch (books only, `--no-trades`). Books cover `BOOK_TYPES`, with PLAYER_GOALS at
the 0.5 line only (`BOOK_STRIKES`, from 2026-11-27). With trades on, each run also looks up, with the
read-only key, every modelled-type market (`BOOK_TYPES`) traded on the last 7 trade days to yesterday
that is not yet saved and not in the current open-market list, into `market_history/markets.csv`
and `events.csv` (`backfill_nhl_novig_history.update_history`; only SETTLED markets are saved, others
are retried; result in `observation_summary.json` `market_history`, a failure is `market_history_error`;
added 2026-11-26 so the season replay and markout studies stay current). Output:
`artifacts/operational/nhl/novig/season=<s>/slate_date=<d>/observation=<utc>/` (`markets.json.gz`,
`events.json`, `books.csv.gz`, `observation_summary.json` with markets listed, slate events, books
requested and fetched, orders, failures, trade days saved; status `COMPLETE`, `PARTIAL` or
`NO_SLATE_EVENTS`). Read-only; no model and no watch reads it. Novig's site terms page did not load
(2026-11-22); the trade files are published for public use.
Read-only key and season backfill (operator 2026-11-22). The pipeline holds only a
`trading::read` key on an empty subaccount (`proppadia-research`; no orders, no money), in
`backend/.env` as `NOVIG_READ_KEY_ID` and `NOVIG_READ_PRIVATE_KEY_B64`, made once by the operator
with `backend/nhl/scripts/setup_novig_read_key.py` (management key pasted, never stored). Requests
are signed by `backend/nhl/novig_api.py` (NOVIG-V3; checked against Novig's 30 signing vectors,
`backend/tests/fixtures/novig_signing_vectors.json`). Limits on this key: history 512 tokens,
refill 4 per second; read 64, refill 16. `backend/nhl/scripts/backfill_nhl_novig_history.py`
(resumable) saves every published trade day from `--first-date` (2026-09-25) like the collector,
then looks up each traded NHL market of the modelled types once (`GET /v3/history/markets/{id}`:
player and line, strike, event, each outcome's settled status) into
`artifacts/operational/nhl/novig/market_history/markets.csv`, each event once
(`GET /v3/history/events/{id}`) into `events.csv`, failures into `lookup_failures.csv`.
The collector keeps this current daily for `HISTORY_TYPES`: the modelled types and, from 2026-12-01,
ASSISTS (assists has no order books and no paper lane).

Novig paper-maker ledger (operator 2026-11-22: "build that"; P2.65; paper only, no order is
sent and no money moves). After each Novig capture, `backend/nhl/novig_paper_maker.py` posts paper
maker orders for the slate's Points 0.5, SOG 1.5 and 2.5, Saves, and (from slate 2026-11-27,
operator 2026-11-26) anytime goals (PLAYER_GOALS 0.5) markets whose game starts 1 to
6 hours later (each market once per slate): fair = midpoint of the two sides' best bids in the
captured book (a book row is a resting order to buy that outcome), ignoring any price level worth
less than $1 to buy (operator 2026-11-23, from the 2026-11-23 14:30 capture on), skipped when either
side has no bid or the gap exceeds 6 points; one order on each side at fair minus 1 point and, for markets
first posted after 2026-12-01 12:30 PT (operator: "yes, add a 2 point margin"), a second at fair minus 2 points, rounded down to
Novig's price grid, 1,000 contracts ($10 payout), resting until puck drop. When a run saves the
slate's trade file, the ledger fills each order from the takers who bought the other side at a
price above 1 minus ours (equal price is behind the queue) between posting and puck drop, and
settles it from Novig's market history (read-only key). Each filled contract pays what Novig
settled it at: 1 for a win, 0 for a loss, and for a void (player did not play) Novig's settled
value, e.g. 0.371 (operator 2026-11-24; earlier, voids were left unscored). The season replay still
drops voids. Output under `artifacts/operational/nhl/novig/paper_maker/`:
`season=<s>/slate_date=<d>/orders.csv`, `graded.csv`, and `summary.csv` (season to date by line and
side). Rows carry `margin` (0.01 or 0.02; rows without it are 0.01) and `summary.csv` reports each margin apart. The two are
separate what-if ledgers on the same markets and the same takers can fill both: never add them. Compare them on the markets that
have both. Skip filter (operator 2026-11-25, "Add the filter"): every order is still posted to the
paper ledger; `skip_reason` marks the ones a live maker would not post, from the latest input watch
run at or before posting (`watch_run`): `unexplained gap` (the player has a gap the watch could not
explain, any lane: both sides of all his markets) and `role down Over` (SOG Over orders for a
role-down player). `summary.csv` gives each line for `orders_set` all, kept and skipped (orders with
no watch run are in all only). Slates 2026-11-22 to 11-25 were marked afterwards from the watch runs
that existed at their posting times. Model agreement (operator 2026-12-07, P2.65; measurement only, order prices unchanged):
each paper and live order carries `model_p` (the production model's probability for its side), `model_edge` (model_p minus
maker_price) and `model_file` (the slate's latest 8rain upload file exported at or before posting, the fair the station
shows; SOG, Points and Saves; anytime goals has no model and stays blank). `summary.csv` adds `orders_set` model_for
(edge above 0) and model_against. Paper slates from 2026-11-22 and live slates 12-04..12-06 were filled in afterwards from
the upload files that existed at each posting time; the 12-07 live ledger was left to the running loop. A ledger failure is recorded in the capture's summary (`paper_maker_error`) and never stops
the capture. Season replay with the same fill rule:
`backend/nhl/scripts/research_nhl_novig_paper_maker.py`. Market listings carry Novig's fee terms
(`fee.charged: WHEN_LIVE`): pregame trades are not charged.

Novig live maker (operator 2026-12-03: "let's set up a live trading"; P2.116; real money, operator-run only). The pipeline never
runs it. `backend/nhl/scripts/novig_live_maker.py` builds orders by the paper maker's rules (`build_orders`, its skip flags)
for one line, SOG 2.5 Under at fair minus 1 point. Each order pays $10 (1,000 contracts) and is post-only (`tif` PO), with a
`ttl` that expires it 30 minutes before puck drop (`EXPIRE_BEFORE_START_MS`; operator 2026-12-12, "Yes, 30 minutes"; puck drop
before that; evidence in backlog P2.116; the paper maker still rests to puck drop). Each game gets at most $25 of stake, and the day's cap is $25 x the slate's games, counting
orders already sent that slate (operator 2026-12-05, "make it $25 per game"; from 2026-12-04 it was $100 split evenly across
the games). Within a game, markets go in Novig market-ID order until its $25 is used.
Rules switched on, from 2026-12-10 (operator, "Yes, switch"): only (c) `books lean Over`, beside the paper skip flags.
(a), (a2) and (b) below stay in the code (`ALL_LIVE_RULES`; `LIVE_RULES_ON` holds the active ones) and skip nothing; their
inputs stay on every order and in the ledger (`model_p`/`model_edge`, `mem_role_*`, `v2_expected_sog`, `opp_sa`,
`books_p_under`) so they can be replayed. Evidence: every combination replayed on 17 saved days (11-22..12-09; the paper
maker's SOG 2.5 Under orders, fills estimated from Novig's public trades, which matched 92.4% of the live fills): books lean
Over alone est +$64.10 on 136 fills, positive in both halves; no rules +$37.91; the full set -$6.76; the against-the-Under,
high-volume and weak-D skips each removed winning fills.
Live-only skips as built (operator 2026-12-08, "remove the orders that will lose"; P2.116 fill study: filled Unders the model
disagreed with ran -17 pts under price, high shooters -16). On top of the paper skip flags, the live maker drops a SOG 2.5 Under
when (a) the model's Under chance at send time is at or below our price: from 2026-12-10 (operator, "I would rather live
test"; "Replace in the rule") the model is SOG_MEM_ROLE (Poisson P(SOG <= 2) from its expected SOG in the slate's latest SOG
shadow run at or before send time; `MEM_ROLE against Under`), and the upload model only for a player MEM_ROLE does not
score (`model against Under`, the rule from 2026-12-08); 12-04..12-09 orders graded on outcome: upload against / MEM_ROLE for
27 won 74.1% at .559, upload for / MEM_ROLE against 12 won 50.0% at .594. Or (a2) V2 expects the player to
take at least 2.3 SOG, any opponent (`high-volume shooter`; V2's `hgb_expected_sog` from the slate's latest daily run at or before
send time; operator 2026-12-09, "Yes, add the rule"; fills 12-04..12-08: these Unders 42 fills won 33.3% at .501, -$76.26,
everyone else +$19.95; team-level opponent strength did not separate fills), or (b) the Under is priced below
.50 (a high shooter) and the opponent allows at least the slate median of shots per game over its last 10
(`opp_d10_sf_allowed_per_game` from the slate's latest SOG feature run at or before send time; `high shooter vs weak D`), or
(c) the other books' median no-vig P(Under) at SOG 2.5, from each player's latest odds snapshot at or before send time (Novig
excluded; pairs whose implied chances sum above `HOLD_CAP` 1.15 are placeholders and dropped, from 2026-12-12), is more than half a point
below Novig's (maker price + margin) (`books lean Over`; operator 2026-12-08, "Yes, add
it"). Rules apply in that order; the first that fits names the skip. A missing model price, V2 figure, opponent figure or book
quote skips nothing. The batch and dry-run lines print how many each rule
removed. The paper ledger is unchanged. Orders, `skipped.csv` and the ledger carry `mem_role_expected_sog`, `mem_role_p` and
`mem_role_edge` beside the upload model's `model_p` / `model_edge`.
Review at send (operator 2026-12-10, "before sending orders a review list is wanted for decision purposes"; "Per game at
send"): before any order goes out, the list is shown by game (operator 2026-12-10, "group by game": each game's header with
its teams, start and dollars of its $25 used; its numbered orders with team codes; its skipped orders and reasons; and any
left out by the $25 game cap, unnumbered), with both model views (upload and MEM_ROLE Under chance and
edge, MEM_ROLE and V2 expected SOG; orders where the two models disagree are marked) and the skipped orders with their
reasons, and waits for `yes` (send all), `no` (send none) or `drop 2,3` (send all but those numbers). Declined orders go to
`skipped.csv` as `operator declined` and are graded with the other skips. After a drop, the game's next orders that the $25
cap had cut (same order as `select`) are listed as a refill and wait for the same `yes` / `no` / `drop` (operator 2026-12-12,
"Yes, refill drops"; before this a drop left that money unspent); a refill answered after the price went stale is not sent.
An answer more than 10 minutes after pricing
(`REVIEW_STALE_SECONDS`) re-prices the game and asks again; an order inside 1 hour of its start is not sent.
Each step's contribution (operator 2026-12-08, "keep track of each steps contribution"): when orders go out, the line's
skip-flagged orders are appended to `skipped.csv` beside `orders.csv` (inputs and reason; nothing sent). `--reconcile` grades
them on Novig's settlement into `skipped_graded.csv` and writes `season=<s>/rules.csv`: per slate, the sent orders (actual
fills and profit) and each skip reason's orders, all on won vs price and on profit had every order filled at the $10 payout.
- The operator runs it, sees the list, and nothing is sent until they type `yes`.
- The trading private key is given at run time (a path to the operator's .pem, or pasted with echo off). It is held in memory
  only and never written to disk, `backend/.env`, logs or the ledger.
  Novig confirms it (a signed read of the subaccount's orders, which places nothing) before any order is sent.
- Setup (one time, operator-run): `backend/nhl/scripts/setup_novig_maker_account.py`. It opens subaccount `proppadia-maker-live`
  with the public half of a keypair the operator made with OpenSSL 3, and issues a `trading::read` key on it. It writes
  `NOVIG_MAKER_SUBACCOUNT_ID`, `NOVIG_MAKER_READ_KEY_ID` and `NOVIG_MAKER_READ_PRIVATE_KEY_B64` to `backend/.env`, and
  optionally funds the subaccount from the cash wallet (amount typed, `yes`; `--fund` for top-ups; `--defund` moves money back to the cash wallet (Novig's other direction; operator-run, management key, best with no orders resting; added 2026-12-05); `--check-transfer <ID>` reads a transfer's status and moves nothing). The management key is
  asked for each run and never saved.
- `--dry-run` lists the orders with no key. `--paper` uses Novig's paper exchange.
- `--balance` reads the subaccount's cash (`GET /v3/account/subaccounts/{keyId}/balance`) and open positions with the
  read key from setup; it needs no trading key and sends nothing (added 2026-12-05).
- Morning approval, `--approve-day` (operator 2026-12-04, for days away at the usual run time): run in the morning, it lists
  the day's games and when each one's orders will go out. After one `yes` and the trading key, the process stays running
  (`caffeinate -i` keeps the Mac awake) and prices each game's orders when the game is 4.5 hours away (`SEND_AT_HOURS`, the
  paper maker's typical posting lead; never inside 1 hour) from the book at that moment with the same skip flags and cap; from
  2026-12-10 that game's review list then waits for the operator's answer before anything is sent (see "Review at send").
  Each game is priced once, as in the paper maker; a game with no priced market yet is tried again at the next 5-minute poll.
  It stops when every game is handled or the cap is reached. If it is interrupted, nothing more is sent; running it again
  resumes from the ledger without sending a market twice. `--approve-day --dry-run` shows the schedule only.
- Retries happen only on 429/503. A connection error after sending stops the run, so a retry can't place a second order.
- Ledger: `artifacts/operational/nhl/novig/live_maker/season=<s>/slate_date=<d>/orders.csv`, one row per order sent, with
  Novig's order ID or its refusal code. It holds no key.
- Fills and results, `--reconcile` (operator 2026-12-07, "Yes, build it"; read keys only, sends nothing): pulls the subaccount's
  fills (`GET /v3/portfolio/fills`, the maker read key from setup; one page of 500, warns if full) and each accepted order's
  settlement (saved `market_history/markets.csv` first, else a read-only `/v3/history/markets/{id}` lookup, not saved). Writes
  `graded.csv` beside each slate's `orders.csv` (accepted orders only: filled contracts, fill count, first fill, cost, status,
  settled value, return, profit; voids at Novig's settled value; profit blank until settled, 0 when unfilled) and
  `season=<s>/summary.csv`, rebuilt from every graded slate: orders, fills, fill rate, settled stake and profit, ROI, won/lost/void,
  high shooters (Under priced below .50) apart, running stake, profit and ROI. `--slate-date` regrades one slate.

06:00 PT odds-only trial (operator-approved 2026-10-22; slates 2026-10-23 to
2026-10-29). `backend/nhl/scripts/run_nhl_early_prop_odds_trial.py`
(LaunchAgent `com.proppadia.nhl.early-prop-odds-trial`, 06:00 and 06:15 PT,
run under `caffeinate -i`; launchd does not wake a sleeping Mac, so the
operator schedules a 05:58 wake with `pmset` for each trial day)
captures the day's player-prop odds once, for games not yet started, to
measure early coverage and prices against later snapshots and CLOSING:
- Same markets, books and regions as the daily run; phase `EARLY_TRIAL`, one
  snapshot per slate. No predictions, database access or daily-run change.
- The morning run imports the schedule at 07:30, so the trial fetches the
  official schedule itself into `early_trial_schedule/` in the day's odds
  folder (the import's `NHL_SLATE_HEALTH_ROOT` redirect), never the shared
  slate folder.
- It captures only between 05:55 and 06:30 PT (a missed job run on wake is
  logged `OUTSIDE_CAPTURE_WINDOW`), skips once a snapshot exists, and does
  nothing outside the trial dates (`TRIAL_INACTIVE`), so it stops spending
  after the week even if left installed. Decisions go to
  `early_trial_capture_log.jsonl` in the day folder. About 21 credits per game.
- Status (2026-10-30): the trial is over and analysed (NHL Backlog P2.28;
  all seven slates, 47 of 48 games, 705 credits). The script now logs only
  `TRIAL_INACTIVE`. The LaunchAgent and its template were removed on
  2026-11-03 with the scheduled daily runs above (the script stays for the
  record; rollback restores it).

- Daily lanes. Phoenix Points and Saves input preparation, the HGB Points
  capture, and the HGB production artifact score every pregame game that has
  inputs. A pregame game with no feature rows or slate identities is recorded
  in `input_excluded_games` (reason `NO_SCORING_INPUT_ROWS`) beside
  `scored_game_ids`; started games remain `started_excluded_game_ids`.
  `eligible_pregame_game_ids` keeps meaning "not yet started". The production
  artifact still fails unless its gap equals the capture's recorded exclusion
  (`HGB_PRODUCTION_CAPTURE_INPUT_EXCLUSION_MISMATCH`).
- Reconciliation chronology. SOG and cross-market FINAL_PREGAME cards are
  checked per game against each predicted game's own start, not the slate's
  first puck (`IMMUTABLE_SOURCE_OBSERVED_AFTER_GAME_START`). A cross-market
  card captured after an earlier game started carries only the later games;
  it must equal the canonical slate minus its recorded
  `started_excluded_game_ids`, each truly started before capture
  (`IMMUTABLE_CROSS_MARKET_STARTED_EXCLUSION_INVALID`), and grading stays bound
  to the full canonical slate. The SOG production reference summary grades
  predicted games and lists eligible games without predictions.
- Per-game prediction source (2026-10-21). The performance summary's
  production SOG reference and the Points HGB grade use the resilient
  selector (`postgame_reconcile.resilient_finalization.select_latest_atomic_sources`,
  `NHL_RESILIENT_PREGAME_FINALIZATION_V1`). Every daily run whose SOG lane
  completed, and every HGB capture, is a candidate; all stay retained, and
  each player-line (SOG) or player-game (Points) is graded from its latest
  source whose feature cutoff, prediction and publication all precede that
  game's own scheduled start (`canonical_admitted_slate.csv`). Proofs:
  - prior-day certificate and roster from the parent daily receipt, re-verified
    by `reconciliation_certificate.daily_receipt_source_proofs` (runs before
    2026-10-18 re-verify from the prior-day package they recorded);
  - SOG identity uses the fixed arm `PRODUCTION_REFERENCE` with the fitted
    model identity; Points uses `NHL_POINTS_COUNT_HGB_V1` with the fixed
    construction `POISSON_SURVIVAL_FROM_FROZEN_HGB_EXPECTED_COUNT` (changed
    2026-10-25, P2.31; it was the capture's fitted identity), so a mid-day
    fitted-artifact change still grades each player-game once, from its latest
    pregame capture. The grade records `fitted_model_identities` and, per
    contributing capture, `fitted_model_identity_sha256` and
    `model_artifact_sha256`;
  - SOG prediction and publication time are the SOG lane's `ended_at_utc`;
    runs before 2026-10-10 recorded no SOG feature cutoff and use the same
    bound;
  - a run that failed after its lane completed counts when its proofs verify;
    Points combines only captures in the latest capture's production/shadow
    role.
  When more than one run contributes, the summary lists them under
  `source_daily_runs` (SOG) or `source_captures` (Points).
- Participation. Official skater outcomes list only dressed players. When a
  final game's official box score lists dressed skaters for both teams, a
  predicted skater absent from it did not play: SOG grades
  `NO_APPEARANCE_UNGRADED`, Points `NONPARTICIPANT_UNGRADED` with
  `NOT_IN_OFFICIAL_LINEUP`. Without that evidence the row stays unresolved.
  Confirmed non-participants are not counted as unresolved in the
  performance summary, as Saves non-starters already were. Resilient SOG maps
  `PARTICIPATED` to `APPEARED` exactly as the FINAL_PREGAME path does.
- Restatement V4. Sealed packages are never rewritten. Phase restatement
  `NHL_PHASE_RESTATEMENT_V4` writes corrected grades beside each package under
  `postgame_reconciliation/learning_restatements/<slate>/restatement=<id>/`.
  It re-grades SOG and resilient SOG from the package's sealed prediction rows
  and `canonical_skater_outcomes.csv`, and reclassifies Points absences. Only
  previously ungraded rows may change; any other difference refuses the
  restatement. `lineage.json` binds the source hashes (including the skater
  outcomes) and per-lane `grade_changes`. Header-only Moneyline/puck line
  files (slates without those cards) pass through unchanged. All 28 packages
  retained through 2026-10-18 have a V4 restatement.
- Readers. The daily prior-day counts and performance summary read the
  restatement. Research and export code resolves package grade files through
  `backend/nhl/reconciliation_grades.restated_grade_path`, which uses a
  restatement only when its lineage binds that package's manifest and its own
  manifest verifies. Frozen single-package reproductions keep their sealed
  inputs (NHL Backlog P2.21).

Prior-date shot-attempt check. During prior-date finalization,
`seed_skater_logs_for_date.py` reconciles each completed game's official
play-by-play against its box score (`reconcile_attempts_per_skater`, wrapped by
`derive_attempts_from_final_pbp`). Since 2026-10-28 (NHL Backlog P2.37) the
check is per skater: a skater is accepted when his PBP shots on goal equal the
box score; a mismatched skater stays unknown; a goalie's attempt is skipped; an
attempt whose shooter is not a skater or goalie of the owning team leaves that
team's skaters unknown. Game-level problems (not final, game or team identity,
duplicate event ids, no attempt events, no reconciled skater) still leave the
whole game unknown. Unknown is never zero, and populated values are preserved.
The child summary adds `pbp_unresolved_skaters` and
`pbp_unresolved_skater_reasons`. The HGB Points scorer scores an unknown
attempt rate beside a known SOG rate as SOG rate x 1.993 (training median
ratio), not zero; the capture receipt counts these as
`attempts_imputed_from_sog_count`. The run diagnostic
`shot_attempts_source_diagnostics/slate_date=<date>/run_id=<run>/attempt_source_diagnostic.json`
lists failure reasons and, since 2026-10-19, retains the failing game's box
score and play-by-play as `failed_source_<game_id>_<kind>.json` with hashes
under `failed_source_responses`, so a failure can be diagnosed afterward.

Roster coverage is per game (2026-10-22, P2.13): a game is usable only when
both its teams have clean roster evidence. A partial-coverage roster package
excludes the other games with a recorded reason; Points, Saves and SOG predict
the covered games only (see "Roster observations" below).

## Resilient pregame evaluation population

The separately identified `RESILIENT_PREGAME` population supplements the
historical FINAL_PREGAME-only population. Lane phase eligibility is explicit:
Moneyline and Puck Line may use `MIDDAY`, `FINAL_PREGAME`, or `REFRESH`; SOG,
Points, and Saves may use `MIDDAY` or `FINAL_PREGAME`. Each source must pass
its lane's model, feature, identity, receipt, certificate, roster/source,
manifest, and chronology checks. Mainline production V3 and shadow V2 remain
separate populations; Puck Line retains its own model role; SOG arms and
contracts remain separate. Points selects a complete player-game ladder and
Saves a complete goalie-game conditional distribution from one observation.

The common outcome-independent selector is implemented in
`backend/nhl/postgame_reconcile/resilient_finalization.py` and is invoked by
reconciliation. It selects the latest eligible durable publication per
atomic identity; equal-time identical payloads use lexicographic source path,
while differing payloads fail closed. It records the full canonical game set,
missing coverage, proof references, source phase, hashes, model/feature
identities, and chronology. It has no outcome input.

The reconciliation adapter discovers sources only through retained daily
parent receipts or a mainline observer receipt that links the independent
Points/Saves/SOG child receipt. It verifies source manifests, prior-day
`CERTIFIED_FINAL` packages, date-bound complete roster packages where
applicable, source identity, atomic ladder/distribution integrity, and
per-game feature/publication chronology. Supported independent sources are
Moneyline/Puck Line `MIDDAY`, `FINAL_PREGAME`, and `REFRESH`; SOG, Points, and
Saves `MIDDAY` and `FINAL_PREGAME`. Moneyline V3 production and V2 shadow,
Puck Line, SOG contract arms, Points model ladders, and Saves conditional
distributions remain separate atomic populations.

After a zero-game prior day (an off day, such as the Christmas break) the
receipts and observers carry a `VERIFIED_EMPTY_SCHEDULE` certificate instead
of a package. The adapter re-verifies it against the retained empty official
schedule (`slates/<prior date>/`) and accepts it like `CERTIFIED_FINAL`. Every
certificate comparison (receipt, observer readiness evidence, child status,
recorded `certificate_sha256`) uses one identity,
`reconciliation_certificate.certificate_identity`: the package manifest hash
for a reconciled day, the retained schedule response hash for an off day. A
recorded identity that differs from the re-verified one is not accepted.

Current source-proof boundary: daily-parent-bound Moneyline/Puck Line outputs
and observer-parent-bound Points/Saves/SOG sources are discoverable. A
standalone mainline Moneyline/Puck Line observer receipt that lacks a distinct
feature-cutoff timestamp is recorded as
`RESILIENT_CROSS_MARKET_FEATURE_CUTOFF_UNPROVEN`; its prediction timestamp is
not substituted for missing cutoff proof. Historical SOG packages without an
exact source receipt and durable-publication evidence are unqualified. The
SOG producer writes readiness evidence and a completion marker; its child
status receipt now records publication confirmation after the final manifest.
Points/Saves child receipts likewise record publication confirmation after
their atomic package publication.

The append-only reconciliation package now includes
`resilient_finalization_index.json` and separate `graded_resilient_*.csv`
artifacts with source, parent receipt, certificate, roster, and payload hashes.
Its summary reports lane coverage and per-output denominators. The established
`graded_*.csv` FINAL_PREGAME population and its resolver remain distinct. The
command uses an explicit resilient mode to let official outcome reconciliation
continue when a FINAL_PREGAME card is absent; the absent legacy prediction is
classified ungradeable, while resilient selection independently uses only
verified retained evidence. Duplicate, corrupt, contradictory, or invalid
present cards remain blocking. Quote matching and observed-price returns are
not part of prediction-quality grades. No historical grade or source capture
is rewritten.

Historical sources without embedded readiness proof qualify only when an
exact linked retained observer/daily receipt proves the certificate and roster
evidence. Earlier daily receipts may bind certification through an exact
`REUSED_VALID_PACKAGE` path and `FINAL` status; the referenced package is still
fully hash, date, completion, official-outcome, and exact-game-set validated.
Standalone captured prop status receipts that do not link their package to the
parent certificate and roster remain unqualified. The resolver reports that
proof gap and does not infer linkage from neighboring receipts.

Prop durable-publication proof must come from the exact captured child status
receipt after the immutable package has been published, or from a
hash-bound completion timestamp in that package. An early
`actual_write_timestamp_utc` does not prove completion of the manifest or
publication. A later daily lane end time cannot stand in for an earlier
observer package's publication time. Points/Saves observers now retain
`durable_publication_timestamp_utc` after atomic publication; SOG retains the
same field after writing its completion marker and final manifest. Historical
sources still qualify when their exact contemporaneous parent receipt binds
the certificate, roster, child status, and a valid completion timestamp.

## Prediction evidence classes: research-only classification

Prediction-value validity and compliance with reconciliation-first operations
are separate questions. The existing governed `RESILIENT_PREGAME` definition
continues to require its exact parent/observer receipt, prior-day
`CERTIFIED_FINAL` evidence, applicable date-bound roster proof, manifest-bound
source identity, and durable prestart publication time. A missing receipt does
not by itself establish that a prediction was mathematically invalid, but
neither may adjacent or later receipts be used to assert operational
compliance retroactively.

The following evidence labels are implemented for a separate research-only
evaluation population. They do not qualify a source for governed
reconciliation, model promotion, prospective claims, or replacement of a
legacy grade:

- `VERIFIED_PROSPECTIVE`: an immutable source artifact and its complete input
  snapshot pass hash, model/feature, canonical identity, and atomic-group
  checks; a contemporaneous durable witness binds those exact hashes and
  publication time; each feature cutoff and publication precedes the
  authoritative scheduled start; and no contradictory source evidence exists.
  To additionally claim reconciliation-first operational compliance, the
  source-time parent must bind a valid prior-day certificate and applicable
  roster observation. The label alone does not waive those separate controls.
- `CORROBORATED_PREGAME`: the immutable artifact and input snapshot are
  internally coherent, and explicit per-game prestart times are corroborated
  by contemporaneous retained execution records and the canonical schedule,
  but the durable witness does not bind every source hash or required
  operational prerequisite. This can support only a separately named,
  non-governed retrospective sensitivity analysis, with its own denominator
  and visible evidence limitations.
- `CHRONOLOGY_UNVERIFIED`: chronology rests on source self-assertions or
  filesystem modification times alone; relevant inputs or model identity are
  absent; evidence conflicts; or any prediction may have been made or
  published after its game's start. Exclude it from scored evaluation; it may
  be inventoried as unverified coverage only.

Minimum evidence even for the separate research path is: stable canonical
game/player/market identity; immutable prediction values and verifiable
artifact hashes; model and feature-contract identity; actual retained input
values with an as-of cutoff; authoritative per-game scheduled starts; and a
contemporaneous execution-time witness independent of the prediction file's
self-declared timestamp. Require both cutoff and publication before puck drop.
For Points ladders, Saves conditional distributions, or any multi-arm atomic
group, all values must come from one observation. Ambiguous identities,
conflicting values, corrupt manifests, or after-start timestamps are excluded
or blocking according to scope. No missing value, timestamp, certificate, or
roster proof may be reconstructed.

Bounded artifact inventory and research evaluation are recorded under backlog
P2.17. In brief, the October 18 SOG MIDDAY package contains 1,593 rows for 96
players across games `2026020135` and `2026020136`; its 16:10:14.719263Z
prediction and feature timestamps precede scheduled starts at 22:00Z and
00:00Z. The linked child/mainline receipts corroborate prestart execution, but
do not bind its manifest hash or reconciliation/roster prerequisites. It is
not governed reconciliation evidence. October 17 SOG has 11,262 rows but
lacks source-time certified-history and roster linkage. October 14 prop
packages have valid manifests, input snapshots, and prestart times, but lack
the same governed source-time proof.

The separately implemented research evaluator classifies retained atomic
groups and grades only against independently verified certified-final
outcome packages. On October 14 it selected 497 SOG groups (1,491 rows), 95
Points ladder groups (285 rows), and 9 Saves distributions (117 rows); on
October 17 it selected 3,754 SOG groups (11,262 rows). Those groups are
`CORROBORATED_PREGAME`, not `VERIFIED_PROSPECTIVE`. Replay reproduced retained
SOG, Points, and Saves values and identities from snapshots within `1e-12`;
this does not prove historical input availability at the asserted cutoff.
October 18's 531 SOG groups (1,593 rows) were not graded because no complete
certified-final outcome package was retained. No Points/Saves package was
found for October 17 or 18. October 14 and 17 legacy grade-file hashes were
unchanged. See P2.17 for scored denominators, metrics, and limitations.
The October 18 follow-up found no date directory under retained
`postgame_reconciliation`, so its status remains `NOT_READY`; cross-market
`canonical_outcomes.csv` files do not substitute for certified official
outcomes. The retained SOG source hash and prior legacy-grade hashes still
match. No additional grading run was performed.

### Late outcomes and delayed research grading

Missing a preferred pregame poll never authorizes creating, relabeling, or
backdating a prediction after its game's start. Preserve any retained partial
or otherwise useful source with its original phase and evidence class; missing
procedural proof remains missing. The ordinary prior-day outcome handoff may
later acquire and reconcile official finals, but prediction absence does not
block certification of complete official outcomes in prior-learning mode.
Research grading may proceed only after the exact date-bound official outcome
package is independently verified as complete and `CERTIFIED_FINAL`. Then the
local research evaluator may grade eligible retained observations without
acquisition, database writes, or changes to governed or legacy populations.
If that package is absent, incomplete, corrupt, or not final, the research
result is `NOT_READY`; do not substitute cross-market outcome summaries or
reconstruct outcomes. A later certificate does not upgrade
`CORROBORATED_PREGAME` to `VERIFIED_PROSPECTIVE` without the stronger
source-time evidence required by that class.

Prior-date reconciliation is the first substantive daily operation after the
database connectivity check. Daily work may continue only with a verified,
date-bound complete reconciliation package whose official outcome rows are
FINAL and exactly cover the admitted game set. `NOT_FINAL`, `NO_PACKAGE`,
incomplete outcomes, malformed or corrupt packages, and date/game-set
mismatches block before current-slate schedule acquisition, roster writes,
history ingestion, evaluation, feature construction, predictions, or odds.
`NO_PRIOR_GAMES` is accepted only when the retained official NHL schedule
response and its date-bound health/hash record verify an empty prior date.
A postponed, suspended or cancelled prior-day game (official
`gameScheduleState` `PPD`, `SUSP`, `CNCL`) is void and does not block: the
package admits and certifies the played games, and lists each void game with
its state in `schedule_voided_games.csv` and the summary. The certificate
reports them as `voided_game_ids`; the cross-market prior-day check compares
its certified set with the date's games less those. Void games' predictions
are never graded in any lane (FINAL_PREGAME or resilient); resilient sources
are still verified against the full scheduled slate they were captured for,
and their void-game rows are recorded as excluded (`GAME_VOID_<state>`).
The daily run's prior-date history seeding (goalie and skater logs, roster
refresh, shift charts) receives the certificate's `voided_game_ids` as
`NHL_SCHEDULE_VOIDED_GAME_IDS` and skips those games, so a suspended game's
partial box score does not reach history tables.
A game the official schedule dropped from its date is void as `MOVED` when
its own official box score gives another date; a day on which every scheduled
game is void is certified as `VERIFIED_ALL_GAMES_VOID`, like an off day, with
no package.
Stat corrections (operator decision 2026-10-29, P2.34): predictions are graded
on the official count in the reconciliation package's preserved boxscore, the
way a book settles at game end. Later NHL corrections do not regrade a sealed
package or restate W/L. History tables follow the corrections instead: re-seeding
overwrites `skater_game_logs_raw.shots_on_goal` from the latest boxscore, so
model inputs and training use the corrected count. A log value that differs
from a package's `official_sog` is therefore expected and is not a defect in
either.
Request-level detail is in the Postgame Official Request Accounting Contract.
Official-outcome certification is independent of prediction grading. In
prior-learning mode, a missing immutable lane prediction must remain ungraded
for that lane and must not be replaced with a synthetic capture. Present
duplicate, corrupt, or invalid cards remain blocking. Prior-learning must not
require a missing lane card solely to certify otherwise complete official
outcomes; that lane's grading remains unavailable until valid prediction
evidence exists. Direct reconciliation retains its exact-one-card
requirements.

The host wake event is preparation for early network responsiveness and
availability. No separate NHL stir process or LaunchAgent is identified in
the retained configuration; wake itself does not run NHL code or write NHL
analytical state. A wake or observer poll is not a reconciliation bypass.
Repository command, environment, and sandbox network-escalation rules are
owned by root `AGENTS.md`; this contract does not duplicate them. NHL tests
that require database writes must use an authorized isolated test database.

After that checkpoint, the current-slate schedule and canonical identities are
validated, then the existing governed roster child captures official roster
evidence and transaction-backed player/roster updates in the `roster` lane. It
runs once; explicit roster reuse disables provider fetching. Schedule and
roster failures remain blocking for downstream work. A valid empty current
slate skips the roster child after the prior-date checkpoint.

Points and Saves prediction-only observers retain the complete canonical
schedule spine but determine pregame eligibility separately for each game.
Games already started, or that start before immutable publication completes,
are excluded with manifest-bound reasons. Other future games may still be
captured when their lane inputs qualify. Game and player exclusions remain
visible in the prediction package and observer receipt; partial coverage is
never labeled full-slate coverage. A verified roster observation (complete,
or partial with per-game coverage, see "Roster observations") and certified
prior-day history remain prerequisites. A lane with
no eligible prediction rows creates no card. Reconciliation grades only
retained prediction keys; missing Points predictions remain explicitly
ungradeable and missing Saves predictions remain unpredicted starters or
outcomes. In prior-learning mode an absent Saves card is ungradeable, while a
present invalid or duplicate card still blocks; direct reconciliation keeps
its exact-one-card contract.

Points production arm (operator 2026-12-06, "promote now and demote current production to
shadow"): from the first daily run after 2026-12-06 22:00 UTC the Points lane scores the capture
with the candidate arm `TOTALS_PPU_3S_MRL` (`d4b46203…`;
`points_candidate_shadows.production_predictions`, output under
`artifacts/operational/nhl/points_candidate_shadows/.../arm=TOTALS_PPU_3S_MRL/` with
`"role": "PRODUCTION"`) and `points_predictions.csv` carries its probabilities over the capture's
predicted identities. The capture itself is unchanged: its `predictions.csv` is the goals + assists
model below (2f0824cf), now a shadow. The receipt's Points identity records `production_model`,
`capture_model_shadow` and `fitted_model_evidence.fitted_model_identity_sha256` = the arm's identity;
the database rows carry `--feature-hash NHL_POINTS_COUNT_HGB_V1:<arm identity>`. If the arm cannot
score, the slate keeps the capture model (`CAPTURE_MODEL_FALLBACK`). Rollback: `PRODUCTION_ARM = None`.

HGB Points goals + assists model (2026-11-01, P2.39). Production from the
2026-11-16 slate (manual run 13:35 PT, before every game) is the same recipe refit on
training frames rebuilt from the database with the restored 2024-25 Utah games (P2.57,
route B, operator "Yes, replace it"): `production_2026-11-16_utah_2024/`
(`nhl_points_goals_assists_v3_utah_2024.joblib`, SHA-256 `418ddd39…`, identity
`2f0824cf…`, `freeze_nhl_points_goals_assists.py --utah-2024`); only the 2024-25 prior-season
totals differ from the previous contract, so live inputs are unchanged. One-step rollback:
`CONTRACT_PATH = PP_STATS_API_CONTRACT_PATH` (`c940ae2f…`, which scored 2026-11-15 and the
11-16 05:45-11:30 runs). Before that, from the
2026-11-15 slate (manual run 12:41 PT, before every game), its refit on corrected PP TOI (P2.53, operator "Yes,
replace it"): same recipe, rows, inputs and frozen totals, only
`mean_pp_toi_last10` recomputed from the NHL stats API values (P2.45);
`production_2026-11-15_pp_stats_api/` (`nhl_points_goals_assists_v2_pp_stats_api.joblib`,
SHA-256 `369f3919…`, identity `c940ae2f…`, `freeze_nhl_points_goals_assists.py
--pp-stats-api`). One-step rollback: `CONTRACT_PATH = GOALS_ASSISTS_CONTRACT_PATH`
(`8cda6061…`, which scored 2026-11-01..11-14 and the 11-15 05:45-11:30 runs). The original 2026-11-01 freeze: Frozen under
`artifacts/analysis/nhl/points_hgb_pp_corrected_refit/production_2026-11-01_goals_assists/`
(`nhl_points_goals_assists_v1.joblib`, artifact SHA-256 `c9ac141d…`,
`shadow_contract.json` identity `8cda6061…`, freeze script
`backend/nhl/scripts/freeze_nhl_points_goals_assists.py`): expected points are
a goals HGB plus an assists HGB (production recipe each, `structure`
`GOALS_PLUS_ASSISTS`), on the ten core inputs plus `own_rate_k30`, `own_games`,
`goal_rate` and `assist_rate` (`backend/nhl/points_component_features.py`: the
player's official points, goals and assists, previous season plus this season
so far, shrunk to last season's league per-game rate by 30 games). Under that
contract the exporter adds those inputs from the slate's official outcome
history and the contract's frozen `prior_season_totals.csv` and
`league_rates.csv` (hashes checked; a season with no prior-season row fails
closed). Selected by `CONTRACT_PATH = GOALS_ASSISTS_CONTRACT_PATH` in
`score_nhl_points_hgb_shadow.py`; one-step rollback sets it to
`PP_CORRECTED_CONTRACT_PATH`. The model name stays `NHL_POINTS_COUNT_HGB_V1`;
each capture's `model_identity` records the fitted artifact. The contract's
own `production_status` field was written at freeze time and is not read;
`CONTRACT_PATH` decides what is live. The runtime files (model, contract,
prior-season totals, league rates) are committed; the training and holdout
frames stay local and are regenerated by the freeze script. The input watch's
training ranges cover the ten core inputs only.

Points history window (2026-11-01, P2.39). `prepare_authoritative_inputs`
reads official outcomes from the earlier of 120 days before the slate and
September 1 of the season, so season-to-date counts (`current_season_*` and
the component rates) cover the whole season; the 10-game windows and team
shots keep their own 120-day bound in the exporter. Before this the history
was 120 days only, so season-to-date counts would have been truncated from
about late December.

HGB Points OFFSET+DEFENSE refit (2026-11-01, P2.39; rolled back the same day,
not in production). Frozen under
`artifacts/analysis/nhl/points_hgb_pp_corrected_refit/production_2026-11-01/`
(identity `37771281…`, local research artifact): a Poisson GLM times the HGB
recipe plus `is_defense`. It was selected for about three hours and no daily
scoring run used it; the operator rolled it back because the defense input is
a single level shift that under-predicts high-scoring defensemen. The
plumbing it added stays and is inert for the ten-feature contract: each frozen
artifact names its own `feature_columns` (`scorer.FEATURES` is the production
contract's list, `scorer.CORE_FEATURES` the ten core inputs), the scorer
applies `structure` `GLM_TIMES_HGB_OFFSET` when an artifact declares it and
refuses a missing or non-binary `is_defense` when an artifact uses it, and
`prepare_authoritative_inputs` reads `nhl.players.position` in its read-only
snapshot and writes `is_defense` on the canonical slate (not a model input
under the ten-feature contract).

HGB Points fitted artifact (2026-10-24, P2.31; production until the
2026-11-01 goals + assists cutover, now its one-step rollback). The
PP-corrected refit of the `NHL_POINTS_COUNT_HGB_V1` recipe:
`artifacts/analysis/nhl/points_hgb_pp_corrected_refit/production_2026-10-24/`
(`nhl_points_count_hgb_v1_pp_corrected.joblib`, artifact SHA-256 `94e75216…`;
`shadow_contract.json`, model identity `fb701c67…`, superseding V1 identity
`a53f43d5…`). Same ten features, recipe and Poisson ladder; trained on the
2023-24 history rebuilt from the corrected database with
`export_nhl_points_hgb_features.build_features`. The model name stays
`NHL_POINTS_COUNT_HGB_V1`, so authority, grading and export are unchanged; the
capture's `model_identity.model_identity_sha256` and `model_artifact_sha256`
record which fitted artifact produced each prediction. While it was
production, its rollback was `V1_CONTRACT_PATH` (V1 artifact unchanged under
`artifacts/analysis/nhl/points_leader_validation/2026-10-09/evaluation_season=2025/`).

Production Saves scorer (2026-11-01, P2.41). Saves is scored by
`NHL_SAVES_SHOTS_X_SAVE_RATE_V1` (`backend/nhl/saves_refit_model.py`, selected
by `PRODUCTION` in `backend/nhl/saves_production.py`): expected shots against
for the goalie's team (Poisson GLM on strict-prior team shots-against and
opponent shots-for rates shrunk to last season, last 10, the team's
shots-for, the opponent's shots-against, home, rest, relative to the league's
shots per team-game so far this season) times the goalie's save rate
(previous season plus this season, shrunk to last season's league rate by
1,000 shots) times a fitted scale; negative binomial counts (variance 1.97 x
mean). No calibration layer. Frozen under
`artifacts/analysis/nhl/saves_refit_2026-11-01/frozen_2026-11-01/` (artifact
`dd87bdc1…`, contract identity `14998530…`). Both Saves paths use it: the
daily lane (`score_nhl_saves_with_lineage.py`, same `saves_predictions.csv`
layout, `nhl.predictions` model family `saves_refit`) and the prediction-only
packages grading reads (`prediction_only.core.publish_saves`, model
`NHL_SAVES_SHOTS_X_SAVE_RATE_V1`, `raw_prob_over` equal to `prob_over`,
`run_metadata.saves_model` with the identity and history snapshot). Live
history is read strictly before the slate (skater and goalie logs, slate
season and the one before) in one read-only snapshot; the goalie population,
lines (18.5-30.5, an observed ladder without research behind it) and the
conditional-start semantics are unchanged. One-step rollback: `PRODUCTION =
PHOENIX_V2` restores the previous Poisson GLM with its isotonic 24.5 map.

Saves M2 shadow (from the 2026-11-22 slate, P2.41; operator 2026-11-21
"Shadow M2"). `NHL_SAVES_PULLED_MIXTURE_M2` (`backend/nhl/saves_mixture_shadow.py`)
keeps V1's inputs and replaces only the count distribution: a mixture of a
complete game (negative binomial, mean 1.194 + 0.966 x base, ratio 1.48) and a
pulled starter (ice time under 50 minutes; mean 0.434 x base, ratio 3.57),
pulled share 0.0517, base = V1 expected saves / V1 scale. All parameters
were fitted on the 2025 regular season by
`backend/nhl/scripts/freeze_nhl_saves_mixture_m2.py` (two fits identical;
`artifacts/analysis/nhl/saves_refit_2026-11-01/frozen_m2_2026-11-21/params.json`,
identity `2c0a0d1c…`). No calibration layer. After each new Saves
prediction-only package, the Saves observer
(`nhl_prediction_only_common.observe`) writes the shadow package with the
same run_id under `artifacts/operational/nhl/saves_m2_shadow/season=/slate_date=/phase=/run_id=/`
(`shadow_predictions.csv` at lines 14.5-39.5, the range the books quote,
and `manifest.json` with source, params and module hashes). The capture never
blocks or changes production; its result is recorded as `saves_m2_shadow` in
the observer status (`FAILED_WARN_ONLY` on error). Production, uploads and
the governed grades are unchanged. Graded by
`backend/nhl/scripts/grade_nhl_saves_m2_shadow.py` (paired with production on
the same run_id; spines: production's ladder, lines BetOnline/Novig/Pinnacle
quoted before the game, lines any book quoted; output under
`saves_m2_shadow/grades/`). Promotion follows route A of
`docs/nhl/model_promotion_rules.md`, with quoted lines at the operator's books
as the deciding level.

Points line-role shadow (from the 2026-11-22 slate; operator 2026-11-21
"Build line-role input"). `NHL_POINTS_GOALS_ASSISTS_ROLE_R2`
(`backend/nhl/points_role_shadow.py`) is the production goals + assists recipe
(same 2023-24 training frame, inputs and hyperparameters) plus seven line-role
inputs from official skater logs (`backend/nhl/points_role_features.py`):
previous-game ice-time rank within the team's forwards or defensemen, its
last-3 mean, the same for even-strength time, previous-game power-play time,
top-five power-play share over the last 3 and share of team power-play time
over the last 3; strictly earlier games of the same season; positions from
`nhl.players`. Frozen by `backend/nhl/scripts/freeze_nhl_points_role_shadow.py`
(`artifacts/analysis/nhl/points_hgb_pp_corrected_refit/role_shadow_2026-11-21/`,
identity `18b39443…`, two refits identical; no calibration layer). After each
production Points capture the daily run scores the same capture's
`features.csv` and captured skater logs and writes
`artifacts/operational/nhl/points_role_shadow/<same relative path>/`
(`predictions.csv`, `manifest.json`); the result is recorded as
`points_role_shadow` in the Points prediction identity and never blocks
(`FAILED_WARN_ONLY` on error). Production, uploads and grades are unchanged.
Graded at Points 0.5 by `backend/nhl/scripts/grade_nhl_points_role_shadow.py`
(paired with the production capture behind each governed row; against the
market's two-sided no-vig).

Production SOG is MATCHUP_SOG on V2 (2026-12-13, operator "Switch to matchup
sog"; receipt identity `hgb_count / NHL_SOG_COUNT_HGB_V2_MATCHUP`). Inside the
daily run, V2 (next paragraph) scores the slate, then
`sog_matchup_shadow.production_predictions` multiplies each model row's
expected SOG by the opponent factor to this season's bend, recomputes the
Poisson probabilities and writes `sog_predictions_wide_calibrated.csv` in the
same layout. Those rows carry `poisson_source` = `hgb_matchup`;
`formula_fallback` rows are unchanged. `sog_hgb_features.csv` keeps V2's own
`hgb_expected_sog`, which the SOG shadows, the input watch and the live maker's
`v2_expected_sog` read. The lane output's `production_derived` records the bend
used. If the step cannot score, the run keeps V2 (`hgb_count` rows, V2
identity) and `production_derived.status` says `FALLBACK_TO_V2`. Row identity
comes from `poisson_source` (`sog_hgb_count_model.row_model_identity`), not the
date. A slate graded from both models (2026-12-13, switched between runs) names
both and counts for neither model's record. Weekly EV band tables use
MATCHUP_SOG's shadow predictions before its first production slate. The shadow
lane keeps writing `arm=MATCHUP_SOG/` and V2 stays graded beside it. Rollback:
`PRODUCTION_DERIVED = None` in `backend/nhl/sog_hgb_count_model.py`.

SOG base scorer (2026-10-25, P2.33; V2 from the 2026-11-15 slate, P2.51;
production alone until 2026-12-13). The base is the frozen HGB Poisson count model
`NHL_SOG_COUNT_HGB_V2` (receipt identity `hgb_count / NHL_SOG_COUNT_HGB_V2`,
scorer `backend/nhl/sog_hgb_count_model.py`, artifact
`artifacts/analysis/nhl/sog_hgb_count_model/frozen_2026-11-15/nhl_sog_count_hgb_v2.joblib`,
SHA-256 `197d6f10…`, pinned in the scorer): V1's recipe refit on the corrected
PP TOI (P2.45). V1 (`frozen_2026-10-25/nhl_sog_count_hgb_v1.joblib`,
`f7bf625d…`) scored slates 2026-10-25..11-14 (and the 2026-11-15 05:45 and 08:30 runs) and is the one-step rollback
(`NHL_SOG_HGB_VERSION=V1`). The 8rain export, all-candidate evaluation, weekly
evaluation and plus-money price view label and window SOG by the model that
scored each slate (`hgb_identity_for_slate`; the daily summary's
`models.sog.reference.model_identity.model_version`). The daily run still scores the
Poisson formula (`score_sog_poisson_baseline.py`) first, into
`sog_predictions_wide_formula.csv`; the formula's scored rows define the
population, and the HGB model rescores them from strict-prior skater logs
(read-only) into `sog_predictions_wide_calibrated.csv` with the formula's
exact column layout (`poisson_source` = `hgb_count`, or `formula_fallback`
where a player has no qualifying history). The `legacy_sog` lane, its fitted
model evidence, `nhl.predictions`, the 8rain export and governed grading read
that production file as before, except that from 2026-11-11 the 8rain export
drops `formula_fallback` rows (summary `formula_fallback_player_games_excluded`)
and the all-candidate evaluation labels them `poisson_baseline/baseline_v1`, so
the retired formula's guess is never published or graded as the HGB model
(NHL Backlog P2.48); the lane output also records the HGB history
SHA, artifact SHA, the formula file and the per-row feature file
`sog_hgb_features.csv`. The retained SOG feature package binds the formula's
inputs to the formula's own output. The formula is a shadow
(`NHL_SOG_POISSON_FORMULA_V1`, lane `sog_poisson_formula_shadow`, captures
under `artifacts/operational/nhl/sog_formula_shadows/`). **Retired 2026-11-16** (NHL Backlog P2.59, operator
"Retire all twelve"): the formula shadow, SHRUNK_180, D10/D20 divergence, both
fixed blends and the structural correction no longer score; their lanes close as
`RETIRED` (`cli.RETIRED_SOG_SHADOW_LANES`), and the SOG prediction-only observer
(cold-start arms A-G) is no longer called by the cross-market capture (its link
reads `RETIRED`, so resilient grading has no new SOG rows). Captures and grades
already written are kept. Market comparisons (two-sided lines, price view, input
watch) find production SOG predictions through the production feature-input
capture `sog_feature_inputs/` (latest complete run per slate), not the retired
fixed-blend manifest (2026-11-29; NHL Backlog P2.59). The defense-surprise shadow was retired the same day and no longer runs by default (`NHL_SOG_DEFENSE_SHADOW_ENABLED=1` for a replay). The text below describes them as they ran. Formula-variant
research shadows (fixed blends, D10/D20 divergence, structural correction,
defense surprise) keep reading the formula file; the SHRUNK_180 shadow pairs
with production. The fixed-blend, divergence and structural lanes (and the
divergence and structural manifests) record `production_model_identity` as the
actual production SOG model and `comparator_model_identity` as
`poisson_baseline/baseline_v1`, the formula file they pair against; their
`*_vs_production` grade fields therefore compare against the formula, and the
daily summary labels the divergence comparison "vs the Poisson formula".
Captures before 2026-10-28 still list the formula as production. Grading accepts either identity
(`PRODUCTION_SOG_SCORERS` in `performance_summary.py`), so slates before the
cutover keep the formula as production. One-step rollback:
`NHL_SOG_SCORER=poisson_baseline` (the formula writes the production file and
the HGB model returns to its shadow lane).

Game-market roles in the daily performance summary (2026-10-26). Moneyline
shows `Production (<model>)` from the governed grades and, when present,
`Shadow (<model>)` from the cross-market grade package's
`graded_moneyline_shadow_results.csv` (V2 since the 2026-10-14 cutover). The
challenger file still grades V3, which is now production; when its model equals
production it is not shown, so slates before the cutover keep `Challenger
(V3)` and no duplicate shadow. Puck Line shows `Reference (<model>)` and
`Challenger (<model>)` (slates before 2026-12-07; see "Puck Line lane dropped").
The weekly evaluation takes the Moneyline shadow's
daily record from those grade packages for days whose summary does not carry
it (each game's latest grade).

### Puck Line lane dropped (2026-12-06)

Operator 2026-12-06: "drop puck line" (NHL Backlog P2.35). From the 2026-12-07
slate the daily path no longer scores or grades Puck Line (reference
`NHL_STANDARD_PUCK_LINE_SIMPLE_BASELINE_V1`, challenger
`NHL_PUCK_LINE_SHOT_PRIOR_CHALLENGER_V2`). All history stays.
- Switch: `puck_line_stopped_from_slate` in
  `backend/nhl/cross_market_shadow/activation_v1.json` (first slate without
  Puck Line). Removing the field turns the lane back on; both parameter files
  are kept.
- Capture: no `puck_line_v1_immutable_predictions.csv`, no
  `puck_line_v2_shot_prior_*` files and no `graded_puck_line_market_results.csv`
  placeholder. `daily_execution_status.json` records
  `puck_line_lane: {"status": "DROPPED", "stopped_from_slate": ...}` and
  `puck_line_v1_predictions_created: 0`. The shot-prior features that Moneyline
  V3 production uses are still built; Moneyline output is unchanged
  (rehearsal of the 2026-12-06 14:35 ET capture: all eight Moneyline files
  byte-identical). Puck Line prices still arrive in the same mainline odds pull
  and stay in the market observations; the odds pull is unchanged.
- Grading: the capture grade package grades Moneyline only when the capture has
  no Puck Line file (`grading_status.json` `puck_line_lane: DROPPED`).
  Reconciliation accepts a missing Puck Line file only when the capture records
  the drop, and writes a header-only `graded_puck_line.csv`, so the
  certificate's required files are unchanged. A capture without the drop record
  still fails closed on a missing Puck Line file.
- Earlier slates: captures before 2026-12-07 keep their Puck Line files and
  still grade (and regrade) exactly as before.
- Station upload: the 8rain export carries no `spread` (Puck Line) rows for a
  dropped capture; until the drop it sent the V1 reference's -1.5/+1.5 rows.
- Daily summary: the Puck Line section reads "Dropped by the operator
  2026-12-06" for slates from the stop date with no Puck Line grades.

Site market lines (2026-11-30, NHL Backlog P2.69). Lane `site_market_lines` runs
after `input_watch` in odds runs (`SKIPPED_ODDS_NOT_REQUESTED` otherwise) and calls
`backend/nhl/scripts/publish_nhl_site_market_lines.py --write` with the NHL operations
login. It writes `nhl.site_market_lines`, one row per two-sided SOG (1.5/2.5/3.5) or
Points (0.5/1.5/2.5) line of a game that has not started: the run's production
P(Over) and model version, the market's median same-book no-vig P(Over) (the input
watch's rule, `HOLD_CAP` included) and book count, and the best Over and Under price
in the game's newest observation, and `watch_note`, the same run's input watch reason to be
careful with the model's side (skip, unexplained gap, or role change; none otherwise). From 2026-12-01
(P2.71) `LISTED_OUT` and `MAY_NOT_PLAY` come first and mark every row of a player in that run's
`news.lineup_out`; they refresh only when a scheduled run publishes. Each run replaces a game's rows per prop; the
table's row-level security refuses any write once `nhl.games.start_time_utc` has
passed, so each game's last pregame rows stay (a refused game is listed in the lane
output). No provider requests. Non-blocking: a failure is `FAILED_NONBLOCKING`, which
shows as `READY_WITH_BOUNDED_LANE_WARNING`. The late lineup watch does not publish.

Input watch (2026-10-28, NHL Backlog P2.38). Lane `input_watch` runs after
production SOG, Points HGB and the odds observation, before
`research_integrity`. It is read-only (no database access, no provider
requests, predictions unchanged) and non-blocking: a failure is
`FAILED_NONBLOCKING`, and flags never change the run classification. Output:
`artifacts/operational/nhl/input_watch/slate_date=<d>/run_id=<r>/`
(`input_watch.json`, `input_watch.md`, `SHA256SUMS`), and the console line
`NHL_INPUT_WATCH=flags=<n> <flags> path=<md>`. Contents
(`backend/nhl/input_watch.py`): (1) input sanity per player: impossible
values (attempts below shots, team shots outside 15-45, shot share outside
0-0.5, PP TOI above TOI), substituted attempts, and Points inputs outside the
frozen model's training p01-p99
(`backend/nhl/config/points_hgb_training_feature_ranges.json`); a check is a
flag when any impossible value appears or more than 10% of players are out of
range or missing (2% for substituted attempts); (2) the ten largest gaps per
lane between model P(selected side) and the median same-book no-vig market
probability on two-sided lines observed before the watch ran (pairs summing
above 1.15 are exchange placeholders and dropped from every watch market
figure from 2026-11-17, P2.61; quote matching
reuses `export_nhl_all_candidate_evaluation.load_retained_quotes`), each with
reasons: rule reasons from P2.29/P2.37 and inputs at least 1.5 standard
deviations from players the market prices within 5 points on the same line;
(3) the prior date's shot-attempt source diagnostic (games dropped is a
flag). SOG inputs are checked against
`backend/nhl/config/sog_hgb_training_feature_ranges.json`, built from the
frozen SOG model's training frame rebuilt read-only on 2026-10-28 and
hash-verified against its contract. `league_prior` is constant for a season
(last season's league rate by position), so a new season is reported out of
range but not flagged.

Role changes in the input watch (2026-11-06, NHL Backlog P2.44). The report
opens with "Role changes vs last season": tonight's players (5+ games this
season, 20+ last regular season) whose last-10 TOI moved 2.5+ minutes or
power-play TOI 1.0+ minutes from last season's per-game average. Last season's
PP time is first scaled by tonight's players' overall PP change (league PP
time per skater ran ~31% higher in 2026 than 2025; P2.45), so a league-wide
shift is not a role change. Each player shows TOI two seasons ago / last /
now, points per game for the same three seasons (from the production Points
contract's `prior_season_totals`), and model vs market P(Over) at Points 0.5
and SOG 1.5 (median same-book no-vig, two-sided lines only). The role's
direction (UP/DOWN) comes from the moves that pass their threshold; it is
MIXED only when TOI and PP time both pass and move opposite ways (2026-11-07:
a small move below threshold no longer makes a role mixed). The read compares
the role's direction with the Over gap: a gap under 5 points is agreement; a
role up with the model below the market (or down and above) reads "model
likely behind the role change". The table lists disagreements; agreeing and
unquoted players are named or counted below it. A role change is also the
first reason on any of the ten largest gaps it explains. Last season's usage
is read from `artifacts/operational/nhl/input_watch/prior_season_usage.csv`,
built once per completed season, read-only, by
`backend/nhl/scripts/build_nhl_prior_season_usage.py --seasons <s-2> <s-1>`
(regular season = game type 02); without it the section says unavailable and
the rest of the watch runs. Scheduled runs record the watch's path as
`input_watch` in `summary.json` and on the `NHL_SCHEDULED_DAILY=` line.
The report starts with "Highlights" (2026-11-06, operator request): up to six
"model likely behind" role-change players (model vs market P(Over), TOI and
PP last season to now), any "model ahead" players, the largest gaps whose
first reason is "no input stands out" (likely news the model cannot see), a
role-change players at SOG 1.5 in three Shots lines (2026-11-25, operator "Yes, apply it";
grouped by the 2026-11-24 check, P2.44): role down with the SOG model above the
market by any amount ("the market has been the better guide"), role down with the
model 5+ points below ("the model has been the better guide"), and role up 5+ apart
("neither clearly better; information only"). Each line shows up to six players,
largest gap first, and names the rest without numbers. Before 2026-11-25 a single
Shots line called the SOG model the better guide on all 5+ gaps (from the
2026-11-06 grading, which the 11-24 check did not confirm). Last come the run's
data flags. `backend/nhl/scripts/research_nhl_role_change_reads.py` regrades the
reads for a date range (read-only, output under `tmp/`).

Role changes for players with no full last season (rule W, 2026-11-29, operator
"Yes, wire it in", NHL Backlog P2.67). The last-season read above skips players
with fewer than 20 games last season (rookies, returners). Rule W reads them:
5+ games this season, under 20 last season (0 when absent from the usage table),
and last-5 TOI (`feature_toi_avg_5` in the run's SOG features) at least 1.5
minutes above (UP) or below (DOWN) this season's average (`feature_toi_season`).
TOI only; the features carry no season PP average. Each player shows games this
season / last season, TOI season / last 5, and model vs market P(Over) at Points
0.5 and SOG 1.5, with the same read (`input_watch.json` `role_changes.rookie_players`,
`rookie_status`; report subsection "Role changes, no full last season" below the
role-change table). Role UP with the Points model 5+ points below the market gets
a Highlights line and is a removal candidate (skip the Points 0.5 Under): on
10-26..11-27 those rows went Over 56% against model 30% and market 40% (27 rows;
pooled with SOG 1.5, 38 rows, the market beat the model by 2.36 SE on log loss).
Role DOWN showed nothing and is information only. `research_nhl_role_change_reads.py
--rule-w` regrades it.

Removal candidates graded (2026-11-08, operator request, P2.44). Each watch
grades the prior slate's removal candidates: the Points 0.5 plays on the
model's side for every "model likely behind" role-change player (role up:
Under; role down: Over), the plays the watch says to skip. A player's last
pregame read that day is used (later runs drop started games), and the
direction is recomputed with the current rule. Outcomes come from the newest
complete `postgame_reconciliation/<date>/reconciliation=*` package
(`canonical_skater_outcomes.csv`); a player who did not participate, or a
non-final row, is VOID. Each play is graded at $10 and the market's median
no-vig price for its side, so book prices would pay a little less. The
section (`removal_grades` in `input_watch.json`; "Removal candidates graded"
in the report, with one Highlights line) shows the slate and the season so
far, regraded from every earlier slate with role reads (from 2026-11-06).
Candidates are every such player, not only those that passed a station
search. From 2026-11-29 rule W role-UP players (above, P2.67) are candidates too;
each pick carries `rule` (`P2.44` or `W`), the report marks W players "(no full
last season)", and `removal_grades.rule_w` tallies them for the slate and season. If the prior slate has no watch, no role reads or no outcomes yet,
the section says so and the rest of the watch runs.

Hot streaks in the input watch (2026-11-12, operator: "Yes, add the tag",
P2.49). Watch-only; no prediction, search or upload changes. Each watch tags
tonight's players who cleared SOG 1.5 (2+ shots) or Points 0.5 (1+ point) in
each of their last 3 played games this season, read from the newest complete
reconciliation package per earlier date (`canonical_skater_outcomes.csv`;
non-participation and non-final rows are skipped, not counted as misses).
Each tag shows the model's P(over) and the median same-book no-vig market
P(over) at that line (two-sided quotes before the watch; `–` when none). The
Highlights list puts the model's Over lean over the market first. Each watch
also grades every earlier slate's tags this season as Overs (last pregame
read per player that day): W-L, hit rate vs average market and model, and
dollars at $10 and the no-vig price (tags without a market price are counted
in W-L only). JSON key `hot_streaks`; report section "Hot streaks".

Ice time jumps in the input watch (2026-12-12, operator: "Yes, add it", P2.123). Watch-only; no prediction, search or
upload changes. Lists a player with a SOG or Points market tonight whose last game was 3+ minutes above his prior 10-game
average (8+ games) when a regular at his position (forward 16+, defenseman 19+ minutes over his last 10 games, last dressed
within 15 team games) missed that game and is not back tonight. Back means on a line or pair in tonight's NHL.com article or
a Daily Faceoff report. Tonight's status comes from the `news.lineup_out` sources: out, doubtful, or "no report yet". It
warns against the Under and is not a reason to bet the Over. JSON key `ice_time_jumps`; a Highlights line and the report
section "Ice time jumps while a regular is out".

Goalies in the input watch (2026-11-13, operator: "Yes, add the flag", P2.7).
Watch-only. The production moneyline model has no goalie input, so each watch
lists every game's projected starters next to the model's favorite: G1 from
the newest NHL.com lineup capture that covers the slate (P2.47; an article
published on the slate date gives its "TODAY" rows, one published earlier its
rows under the slate's weekday, so a game posted a day early is read from the
previous date's capture; pages are re-parsed with the current parser), and
each team's starts leader this season from official starts in the newest
complete reconciliation per earlier date (`canonical_goalie_outcomes.csv`,
`actual_start_flag`; named once he has 3 starts). A projected goalie who is
not the leader is a backup below 40% of his team's starts and a tandem at or
above. The favorite, its probability and back-to-back flags come from
`moneyline_production_predictions.csv` in the newest complete cross-market
capture for the slate. The watch runs in step 01, after that run's lineup
capture (step 00) and before its cross-market step (02), so it reads this run's
lineups and the previous moneyline capture; the first morning run may have no
moneyline capture or no posted starters. Reads
name the side only, with no advice ("backup on the model's favorite (TEAM)",
"backup on the model's underdog (TEAM)", "both teams start a backup", "usual
starters", "starter not posted yet"): the 2026-11-13 season check found no
large backup effect on the model's favorites (P2.7). Regulars out
(2026-11-13, operator: "Yes, add it"): per team, skaters who played 4 of its
last 5 games (newest complete reconciliation per date,
`canonical_skater_outcomes.csv`), ranked by average ice time within
position (F or D from the season's `graded_sog.csv`; unknown counts as F);
the top 6 forwards and top 4 defensemen that are not on the projected lines
or pairs are listed with rank, minutes and the article's injured or
scratched note ("not in lineup" when absent from both). A regular whose last
name appears among the team's listed skaters counts as dressed, so an
unmatched spelling never reads as out. Late scratches show only after the
game; teams whose lineup is not posted read "not posted". Highlights list
each team with a regular out and whether it is the model's favorite. Report
section "Goalies and regulars out vs the moneyline model's favorite"; JSON
key `goalies` (`regulars_out` per team).
Highlights list the backup games. JSON key `goalies`; report section
"Goalies vs the moneyline model's favorite".

Two-sided line level in the daily performance summary (2026-10-28). Next to
the all-predictions tables, SOG production and Points HGB production show W/L
by line and side for only the graded predictions whose exact line had a
two-sided quote: the same book or prediction market quoted both Over and Under
in a retained EARLY/FINAL_PREGAME snapshot (CLOSING excluded) whose quote and
observation precede the prediction, which precedes the scheduled start. One
side quoted, or Over and Under from different books, does not count. From
2026-11-17 a book's pair whose two implied probabilities sum above 1.15
(`two_sided_lines.HOLD_CAP`) also does not count, toward the two-sided keys or
the market no-vig median: it is an exchange placeholder (a thin resting order
at an extreme price, e.g. Under -14000 against Over -475), a side not offered
(NHL Backlog P2.61). Saved summaries and reports are not restated. Matching
reuses `export_nhl_all_candidate_evaluation` (`--price-both-sides`) through
`backend/nhl/two_sided_lines.py`; SOG rows are the summary's own production
grade rows, Points rows are the export's HGB production rows and are shown only
when their W/L equals the governed HGB selected-side record. The level is
descriptive (`affects_grading_denominator: false`), is stored as
`two_sided_lines` on `models.sog.reference` and `models.points`, and, like
market coverage, is left out of the grade projection used to select the
authoritative summary. If odds evidence cannot be read the level shows
`UNAVAILABLE` with its reason and the summary is otherwise unchanged.

Points probability ladders have two construction contracts.
`NHL_POINTS_COUNT_HGB_V1` predicts one nonnegative expected count and derives
the 0.5, 1.5, and 2.5 exceedance probabilities from the same Poisson count
distribution. The thresholds are structurally ordered. Its capture validator
requires exactly those three lines and non-increasing values. A player-game
whose expected count or probabilities are not finite, out of range, or crossing
is excluded on its own (`HGB_INVALID_PREDICTION_VALUE`, `HGB_LADDER_CROSSING`;
NHL Backlog P2.13): `features.csv` keeps every scored identity, `predictions.csv`
only the valid ones, and the receipt records `player_exclusions`. The
deterministic replay must reproduce the same exclusions. The production
artifact accepts a feature identity without a prediction only when it is one
of those recorded exclusions (otherwise
`HGB_PRODUCTION_FEATURE_PREDICTION_IDENTITY_MISMATCH`), leaves it out of the
graded rows, and carries `player_exclusions`; game coverage and the Phoenix
control comparison still use every scored identity. A capture with no valid
prediction still fails (`COHERENCE_FAILED:NO_VALID_HGB_PREDICTIONS`). Frozen Phoenix points scores the
three thresholds with separate binary models, retains `raw_prob_over`, and
applies equal-weight non-increasing isotonic projection
(`EQUAL_WEIGHT_ISOTONIC_EXCEEDANCE_V1`) to published values. Missing/duplicate
lines, non-finite or out-of-range raw probabilities, and model identity
failures invalidate a player-game ladder. The prediction-only publisher
records ladder exclusions per player-game and retains other eligible
predictions. It uses `partition_coherent_ladders`, so a structurally invalid
player-game is excluded in `prediction_exclusions.csv` with decision
`EXCLUDED_INVALID_LADDER` and its reason (`POINTS_INCOMPLETE_LADDER`,
`POINTS_DUPLICATE_LADDER_LINE`, `POINTS_INVALID_LADDER_PROBABILITY`) instead of
failing the batch (P2.13). `construct_coherent_ladders` keeps its whole-batch
failure for the frozen shadow and research callers. Model values and
qualification are unchanged. Raw threshold crossings
from the independent Phoenix models are repaired by the documented projection;
they are not themselves invalid published probabilities. A ladder is valid
only when the required three distinct lines and model identities are present,
raw values are finite and within `[0,1]`, and the published sequence is
non-increasing. The HGB count-derived sequence is checked for exact line
cardinality and ordering at capture validation.

The roster observation is sourced from official NHL team roster endpoints
(`/v1/roster/{team}/current`, with a season-specific resolved path recorded
when applicable). “Complete” means every team appearing in the verified
canonical slate has a source response and every game has normalized rows for
both scheduled teams, with no missing/unexpected teams, conflicting
natural-key values, or divergent repeated team snapshots. It is not a
whole-league roster census nor a guarantee that every dressed player is
present. Player rows missing canonical IDs are counted as exclusions; current
roster membership does not prove game participation.

Package integrity and roster coverage are separate: missing response/team or
per-game coverage makes a package incomplete; malformed source/sections,
conflicting identities, altered manifest files, absent completion marker,
wrong date/game-set binding, or non-prestart observation makes it invalid.
The full-slate verifier (`verify_roster_observation_reuse`) is unchanged and
still requires complete coverage and valid package integrity. There is no
maximum-age check beyond date/game binding and observation before first puck.
Since 2026-10-22 (P2.13) a team-level coverage gap no longer blocks unrelated
games: the writer records it in a separate partial-coverage package, verified
by its own validator, and consumers restrict themselves to the covered games
(see "Roster observations"). Integrity failures still invalidate the whole
package.

### Roster availability incident finding (October 18, 2026)

The retained incidents do not establish one recurring NHL roster-provider,
identity, or database defect. Two distinct operational conditions are
confirmed:

- On September 30, the Points and Saves observers each recorded
  `*_FEATURE_EXPORT_EMPTY` at 14:30:10Z. The same daily run had started at
  14:30:08Z; its existing `refresh_players_and_roster_today.py` child completed
  at 14:32:11Z with an immutable, hash-verified six-team observation and a
  committed transaction (239 player and roster rows). This is a confirmed
  observer/readiness timing race on a successful acquisition, not evidence of
  a failed official endpoint or failed database write. The roster observation
  was prestart, and immutable Points/Saves FINAL_PREGAME captures were later
  retained for the date.
- On October 17, prior-day learning failed before the current-slate roster
  stage; the two retained failed daily attempts recorded the roster lane as
  `NOT_STARTED`. On October 18, the 14:30Z parent failed its governed prior-day
  authority/roster child with
  `IMMUTABLE_SAVES_FINAL_PREGAME_RUN_CARDINALITY:0`; only schedule import had
  completed, and no roster observation or roster database transaction was
  attempted. These are reconciliation/source-certification stops, not roster
  endpoint, normalization, or roster-write failures. Current reconciliation-
  first behavior is intentional and must not be bypassed to recover a pregame
  opportunity.

The October 17 source query and later complete observation are documented in
backlog P2.9. Repeated empty feature exports on other dates are symptoms only
unless their date-bound daily receipt, source-response journal, and database
transaction evidence identify the first failed stage. A later successful
roster package does not prove its source response or database rows existed at
an earlier observer poll. Do not generalize a provider outage,
team-normalization failure, or transaction failure from an empty export.

The durable operating correction is to preserve the single governed roster
child after successful prior-day certification and current-slate schedule
validation, and have observers require its valid same-slate certificate before
feature export. An observer that starts earlier must report the unmet
certificate/readiness condition without treating an empty feature query as a
provider diagnosis. If certification fails, stop and repair the actual
prior-day evidence or contract; do not move roster acquisition ahead of
certification. The current code already enforces the certificate and roster
prerequisites before Points/Saves feature export; natural runs must confirm
that behavior and transaction evidence. Per-game partial coverage (P2.13)
addresses a single team's bad response; it is not a correction for the
confirmed timing incidents and is never written for blocked or late
acquisition (zero covered games writes no package).

Points/Saves observers classify an absent current-slate roster package as
`ROSTER_NOT_READY`, write a lane status receipt, and remain eligible to retry
on a later ordinary poll. They do not start feature export or create a
prediction attempt in that state. A present but corrupt, contradictory,
wrong-date, wrong-game-set, or non-prestart package remains a blocking
validation failure. A verified partial-coverage package is
`VERIFIED_PARTIAL_CURRENT_SLATE_ROSTER`, not a failure. Freshness is established by current-slate date
and canonical game-set binding plus strictly prestart observation; no separate
maximum-age threshold is defined by this contract.

The mainline prior-day source handoff uses the reconciler's `--prior-learning`
mode for authority acquisition, read-only source preflight, database identity
preflight, and execution. In that mode an absent active Saves or cross-market
prediction card is explicitly ungradeable and does not block acquisition or
certification of official outcomes. Any present card is still fully validated;
duplicates and corrupt or contradictory evidence remain blocking. Direct
reconciliation keeps exact-one requirements. Before continuing, the mainline
verifies the completed date-bound reconciliation certificate and checks its
game IDs against the expected prior-date set. A database result with no games
continues only when the retained official schedule independently certifies an
empty date. Child failures retain bounded, redacted stage, exit code, stdout,
and stderr diagnostics in the parent observer receipt.

Official roster endpoints establish observed team-roster membership only.
They do not certify dressed players, lines, availability, or confirmed goalie
starters. Those remain separate evidence and qualification requirements.

### Natural-run verification (October 18, 2026)

Daily run `nhldaily_20261018T183659295070Z_49d62ee8` completed READY from
18:36:59Z to 18:40:32Z. Its October 17 `CERTIFIED_FINAL` package covered all 14
games and completed at 18:12:09Z. The daily implementation validates that
date-bound certificate before current-slate schedule import; the retained
child order places schedule import before the one governed October 18 roster
observation. That observation contains 100 rows from four official NHL API
team-roster responses, covers both scheduled games and all four teams, is
strictly prestart, has no missing teams or conflicts, and has valid manifest
and completion hashes. Its corresponding player and roster-status writes are
recorded COMMITTED.

The same daily graph separately ran `refresh_players_and_roster_today.py`
with `SLATE_DATE=yday` during October 17 history finalization. Its 686-row
committed refresh did not create or replace the October 18 immutable roster
observation. The `refresh_all_team_rosters.py` child is a separate full-league
player and identity refresh. The available receipts and caller inputs support
these as distinct history/full-league preparation stages; no removal is
justified by the current evidence.

The daily run retained both eligible games in SOG (91 scored rows, none
unscored), Points (300 predictions from 100 scoring inputs), and Saves (9
predictions). Their feature cutoff was 18:40:03Z, before the first game start
at 22:00Z; recorded source and prediction hashes match retained artifacts and
model identity checks passed. Its odds observation used 42 of 42 authorized
credits over three network attempts. The Moneyline V3/V2 package is explicitly
`REFRESH` and uses that odds manifest; it is not a FINAL_PREGAME package.

At 18:42:15Z the next retained mainline poll produced a separate `MIDDAY`
capture and used 6 credits. Points and Saves reported
`NOOP_OUTSIDE_PREDICTION_WINDOW`; SOG reported `NOOP_OUTSIDE_WINDOW`. No
FINAL_PREGAME observer card was retained by that poll. Natural acceptance
therefore remains pending for an observer poll within the configured 20–75
minute first-start window, including verified game-level card coverage and
immutable manifests. That poll must also confirm SOG's missing-roster status
classification when the roster package is absent; an outside-window no-op
does not exercise that condition. See backlog P2.15–P2.16.

Before V1, the optional odds step wrote mutable odds files directly, could retry individual
provider calls, and represented failures as empty results. V1 retains the same
comprehensive graph while placing immutable roster evidence before roster DML,
placing prediction durability before optional odds, and binding market builders
only to the current immutable observation. Prediction work does not depend on
odds availability or canonical market matching.

## Odds observations

Each explicit slate/phase attempt is claimed before provider access and is
written beneath:

```text
artifacts/operational/nhl/odds_observations/
  season=2026/slate_date=YYYY-MM-DD/
    observation=TIMESTAMP_STABLE-ID/
```

The package contains `request_metadata.json`, `response_envelope.json`,
`events_response.json`, `raw_response.json`,
`transport_response_bodies.jsonl`, `normalized_odds.jsonl`,
`game_binding.jsonl`, `observation_summary.json`, `SHA256SUMS`, and either
`RUN_COMPLETE.json` or `ATTEMPT_COMPLETE.json`. Transport bodies are retained
in base64 with their exact byte lengths and SHA-256 identities. Request URLs
and parameters are sanitized; credentials and authorization headers are never
written.

Requested markets (`backend/nhl/odds_markets.py`, shared by the daily run and the
per-game CLOSING capture): `h2h`, `totals` (game total goals, from 2026-11-01),
`player_shots_on_goal`, `player_total_saves` and `player_points`, each with its
`_alternate` market. Credits are markets x regions per paid event: 8 x 3 = 24
(21 before totals), 384 at the 16-game request ceiling. `totals` rows are
retained in the observation's `normalized_odds.jsonl` like every market; no lane
reads them yet (input for the Points team-goals research, NHL Backlog P2.39).

Alternate lines in the attachments. The SOG attachment reads
`player_shots_on_goal` and its `_alternate` market. From 2026-11-12 the Points
attachment (`build_points_with_market.py`) also reads `player_points_alternate`
(operator: "Yes, include them", NHL Backlog P2.50): Kalshi posts Points only
there, so before this a Kalshi-only line counted as unmatched. A book's
standard quote wins over its alternate quote at the same line and side; the
median price per side then spans the books as before, so Over-only alternate
ladders can join the Over median. Saves alternates stay out. The evaluation
quote loader and the two-sided line level already read every alternate.

Regions are `us`, `us2` and `us_ex` (`backend/nhl/odds_regions.py`). Books
outside those regions are requested by name in a second call per event
(`NHL_ODDS_SUPPLEMENTAL_BOOKMAKERS`, currently `pinnacle`, operator-approved
2026-11-02 for game lines and props). The provider ignores `regions` when
`bookmakers` is given, so this second call leaves the region books exactly as
before; adding the `eu` region instead would have brought a dozen other books
into every market average. Request plan contract
`NHL_CANONICAL_EVENT_ODDS_REQUEST_PLAN_V3`:
- Credits per paid event are markets x regions plus markets x one region per
  ten named books: 24 + 8 = 32, 512 at the 16-game ceiling. The attempt
  ceiling is 1 + 2 x events.
- The named books' response is merged into the same event's `bookmakers`
  (only the books asked for, never a duplicate key), so `normalized_odds.jsonl`
  and every reader see one more book.
- A failed or malformed named-book response does not fail the observation:
  the region books are already complete. The summary records
  `supplemental_request_count`, `supplemental_merged_count` and
  `supplemental_failed_event_ids`. A named-book credit header above its plan
  fails the observation closed (`FAILED_BUDGET_GUARD`), as for the region call.
- `paid_event_odds_request_count` still counts region calls only.
- An explicit replay (`reuse_observation_dir`) must match the books too, so a
  package captured before 2026-11-02 cannot be reused under the new default.
- The CLOSING and EARLY_TRIAL captures use the same function and also get
  Pinnacle.

The classifications are:

- `CAPTURED_NONEMPTY`: usable price rows exist and at least one provider event
  binds uniquely to the canonical slate.
- `CAPTURED_VALID_EMPTY`: the provider succeeded but returned no events, no
  requested markets, or no usable price rows. The exact empty reason and exact
  successful body are retained.
- `CAPTURED_UNMATCHED`: markets were returned but no provider event bound to a
  canonical game.
- `FAILED_PROVIDER`: transport, HTTP, authentication, quota, or declared
  provider failure.
- `FAILED_MALFORMED_RESPONSE`: the response could not be validated or parsed.
- `SKIPPED_NO_AUTHORIZATION`: odds were requested but credentials or explicit
  authorization were absent.

Captured empty and unmatched observations are nonblocking and yield daily
health `READY`. Provider, malformed, and authorization failures yield
`READY_WITH_ODDS_WARNING` after independent prediction work has completed.
They are never relabeled as successful empty responses.

A create-only claim is scoped to season, Pacific slate date, and phase. Replay
of a completed observation reuses it without provider access. A competing,
stale, or failed claim fails closed with no implicit retry or fallback. The
package records logical and transport counts, every HTTP status, retry and
fallback counts, response identities, matched/unmatched/ambiguous counts,
provider as-of values, and provider credit headers when supplied.

Mutable site files are compatibility derivatives written only after the
immutable package verifies. `odds_nhl_playerprops_today.json` and
`events_today.json` describe the latest successful captured attempt.
`odds_observation_latest.json` identifies that attempt. `odds_latest.json`
remains the latest nonempty captured body, so a valid empty observation cannot
destroy the last nonempty research snapshot. Failed attempts update none of
these files. Prediction/market builders never implicitly read these mutable
files; they accept only an explicitly supplied run-bound observation.

### Player name binding in market attachments

Books identify a player by name only. The SOG and Points attachments
(`build_sog_with_market.py`, `build_points_with_market.py`) and the evaluation
quote loader (`export_nhl_all_candidate_evaluation.load_retained_quotes`) bind
a book name to a slate player through `backend/nhl/market_name_identity.py`:

- A name key (normalized full name, or first initial + last name) prices a
  player only when he is the one slate player who owns it. Ownership comes
  from the slate's own names export, never auxiliary name files.
- A key shared by two slate players prices nobody (the two Elias Petterssons
  on VAN; Anders and Andre Lee on "a lee"). The builders print
  `MARKET_NAME_IDENTITY=` with the shared keys and the bindings used.
- A reviewed binding in `backend/nhl/config/market_name_bindings.json` gives
  a shared full name to one player id, with the evidence recorded there.
  Only the full name is bound; the abbreviated form stays shared.
- The evaluation loader matches by game and full name; same-name players in
  one game follow the same binding rule (never last-row-wins).

Players whose keys are not shared are priced exactly as before. Earlier daily
attachments are immutable and keep their original prices; the weekly
evaluation recomputes two-sided keys under this rule (cache v3).

## Roster observations

The comprehensive runner writes official roster evidence beneath
`artifacts/operational/nhl/roster_observations/`, separately from odds. Each
package binds UTC/PT observation time, phase, parent daily run, Pacific slate
date, canonical game-set hash, game/team/player natural keys, requested and
resolved source URLs and endpoint families, response hashes, exclusions,
duplicates, conflicts, per-game team coverage, `SHA256SUMS`, and
`RUN_COMPLETE.json`.

Repeated or split-squad team appearances remain represented once per
game/team/player even when one identical team response supports multiple
games. A `/roster/current` request and its season-specific resolved endpoint
are recorded distinctly. Divergent repeated snapshots or conflicting
natural-key values fail
before player or roster DML. `/roster/current` is explicitly provenance for a
pregame roster observation, not proof of dressed-game participation.

### Per-game roster coverage (2026-10-22, P2.13)

- Package types. When every game has clean evidence for both teams the
  writer produces the unchanged `NHL_ROSTER_RESEARCH_OBSERVATION_V1` package
  (marker `COMPLETE`). When only some games do, it writes
  `NHL_ROSTER_PARTIAL_COVERAGE_OBSERVATION_V1` (marker
  `PARTIAL_COVERAGE_COMPLETE`, `complete_per_game_coverage=false`), which the
  full-slate validator rejects by construction. It keeps every V1 field and
  file, binds the full canonical game set and hash, and adds the
  manifest-bound `roster_game_coverage.csv` (one row per canonical game:
  `game_id`, `home_team`, `away_team`, `coverage` `COVERED`/`EXCLUDED`,
  `home_team_reason`, `away_team_reason`) and summary fields
  `covered_game_ids`, `covered_game_set_hash`, `excluded_game_ids`,
  `excluded_teams`, `team_failure_details`. `roster_snapshot.jsonl` holds
  covered games only; raw responses and conflicts are all retained.
- Team reasons, in precedence order: `TEAM_NATURAL_KEY_CONFLICT`,
  `TEAM_DIVERGENT_SNAPSHOTS`, `TEAM_RESPONSE_FAILED` (HTTP error or exhausted
  transport after ordinary retries), `TEAM_RESPONSE_MISSING`,
  `TEAM_RESPONSE_EMPTY` (including an empty roster the request journal
  rejected). An empty response is never coverage. A game is covered only if
  neither team has a reason.
- Still fail-closed with no package: a malformed response or section, an
  unexpected team, any journal/redirect/identity integrity error, and zero
  covered games. The governed current-slate roster child records a single
  team's provider failure and continues; other callers of the same script
  (the prior-date refresh) keep their previous behavior. There is no second
  fetch and no retry change.
- States. `verify_slate_roster_coverage` picks the validator by
  `schema_version` and never falls back. The observer gate reports
  `VERIFIED_CURRENT_SLATE_ROSTER` (result unchanged),
  `VERIFIED_PARTIAL_CURRENT_SLATE_ROSTER` (adds covered/excluded game IDs and
  `roster_game_exclusions`), `VERIFIED_EMPTY_CURRENT_SLATE`, `ROSTER_NOT_READY`
  (schedule not imported or no package; retry), or
  `CURRENT_SLATE_ROSTER_OBSERVATION_INVALID` (blocking). The newest snapshot
  is used, as before.
- Daily run. The roster child writes player/roster rows only for teams in
  covered games. The `roster` lane finishes `COMPLETE_WITH_BOUNDED_LIMITS`
  with reason `ROSTER_PARTIAL_GAME_COVERAGE`, and the receipt's
  `roster_observation` lists `covered_game_ids` and `roster_game_exclusions`.
  Saves and Phoenix Points scoring inputs drop excluded games
  (`roster_excluded_games`), and prediction validation rejects any row on an
  excluded game. HGB Points scores from the Phoenix rows; if Phoenix is
  unavailable on a partial slate HGB is blocked. Daily moneyline/puck line is
  `BLOCKED_LANE_LOCAL` with `CURRENT_SLATE_ROSTER_PARTIAL_COVERAGE_NOT_SUPPORTED`.
  `--reuse-roster-observation` still requires a complete prestart package.
- Observers. Points/Saves exclude each uncovered game in
  `game_exclusions.csv` and the observer receipt with reason
  `ROSTER_COVERAGE_EXCLUDED:<team>=<reason>`; their `eligible_game_ids` stay
  time-based and `coverage_status` is never `FULL_SLATE`. SOG drops those
  rows and records them in `excluded_players.csv` with the same reason. The
  mainline cross-market observer reports `FAILED_WARN_ONLY` with
  `CURRENT_SLATE_ROSTER_PARTIAL_COVERAGE_NOT_SUPPORTED` before export or any
  odds request.
- Grading. Resilient grading verifies roster packages through the
  dispatcher. A package bound to a partial roster with any row on an
  uncovered game is excluded as `RESILIENT_ROSTER_GAME_NOT_COVERED`; a Points
  or Saves package's embedded covered games must equal the verified
  package's. The immutable package validator accepts a roster exclusion
  reason only when it is exactly the one the package's partial roster
  evidence names. `daily_receipt_source_proofs` rejects a partial roster
  unless the caller passes `accept_partial=True`; Points HGB evaluation and
  the performance summary do not, so they keep the previous behavior.
- Compatibility. All 104 retained V1 packages (2026-09-24 to 2026-10-22)
  verify unchanged through the dispatcher; no package is rewritten.

## Provisional phase planner

`NHL_FIRST_PUCK_PHASE_PLANNER_V1` is pure and has no provider, database,
scheduler, or filesystem side effects. From the verified whole-slate first
puck it proposes:

- `EARLY = min(06:30 PT, first puck - 4h30m)`;
- `REFRESH = min(13:30 PT, first puck - 2h30m)`;
- `FINAL_PREGAME = first puck - 75m`.

The planner returns no phases for a valid empty slate, never emits a phase at
or after first puck, honors Pacific DST, permits unusually early targets on
the prior Pacific calendar date, and reports `PLANNED`, `DUE`, `COMPLETED`,
`MISSED`, or `SUPERSEDED`. Completed identities are not repeated. Odds
availability is not a planning input.

This contract does not activate the planner. LaunchAgents, the installed
900-second observer interval, and every production schedule remain unchanged.

## Safety and policy

The comprehensive runner performs no odds acquisition without `--with-odds`.
Zero matched markets cannot suppress Points, Saves, or SOG predictions.
Preseason mainline results remain research/non-evaluation, and this capture
contract never publishes, promotes a model, or places a wager. A live daily
run or cadence activation requires separate authorization.
