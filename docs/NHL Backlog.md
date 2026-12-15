# NHL Backlog

Plan date: October 18, 2026
Scope: outstanding NHL operational, source-integrity, and validation work.

## Current Baseline

- Routine NHL access uses separate restricted research, daily-ingest, and
  operations logins; credential and consumer state must be checked before any
  rotation.
- Source corrections and production validation require their applicable NHL
  contracts and separate authorization. This backlog does not authorize
  database access or writes, production execution, credential changes, or paid
  provider calls.
- GitHub-hosted cron automation is retired. NHL scheduling and execution
  remain local to the Mac pipeline; no NHL GitHub workflow appeared in the
  October 17, 2026 remote workflow inventory. No scheduler or database routing
  change is included in that decision.

## Priorities

1. Preserve restricted-access safety and source correctness.
2. Verify production behavior and operational fixes through retained evidence.
3. Resolve documented research-path integrity issues without treating unknown
   observations as verified zeros.

## Priority 1: Restricted Access and Source Protection

### P1.1 Coordinate restricted NHL login credential rotation

- Status: **VERIFIED COMPLETE 2026-10-29 (operator decision; no rotation
  planned).** Sanitized evidence (role names only, no values): the only
  credential source is `backend/.env` (`NHL_DB_ACCESS_MODE=restricted`, no
  legacy fallback; every NHL LaunchAgent passes `--env-file backend/.env`).
  On 2026-10-29 each URL connected as its intended non-superuser login:
  `NHL_RESEARCH_DATABASE_URL` → `proppadia_nhl_research_login`
  (member of `proppadia_research_ro`), `NHL_INGEST_DATABASE_URL` →
  `proppadia_nhl_daily_login` (`proppadia_nhl_ingest`),
  `NHL_OPERATIONS_DATABASE_URL` → `proppadia_nhl_operations_login`
  (`proppadia_nhl_ops_writer`). Consumers: research 26 scripts, ingestion 13,
  operations 2 (`evaluate_sog_predictions.py`, `load_sog_predictions_denali.py`);
  the scheduled daily runs `nhldaily_20261029T143007443803Z_f82a5dcf` and
  `nhldaily_20261029T143347177150Z_*` completed their schedule import,
  protected promotion and SOG prediction steps with exit 0. None of these
  passwords is the owner password (P1.4).
- Prior status: **STATUS UNVERIFIED** — the access plan records that all three
  restricted login passwords were reset after an earlier process-argument
  exposure and that each login subsequently authenticated. Current credential
  state and consumer validation after that reset are not established here.
- References: `docs/contracts/database_write_isolation_plan.md` (NHL
  activation record); `backend/nhl/database_access.py`.
- Completion: confirm the active credentials and every operational consumer;
  coordinate any required replacement through the approved secret path; verify
  all three logins resolve to their intended roles and normal local scheduled
  consumers still work. Retain sanitized evidence without credential values.

### P1.2 Determine applied status of the 32 verified historical PP-TOI rows

- Status: **VERIFIED COMPLETE 2026-10-19 — applied**. The operator ran the
  SQL-editor block at 16:09–16:10 UTC; receipts show 32 original → 32
  corrected, and an independent research-login check confirmed corrected 32
  and no remaining correction-role members. Evidence:
  `backend/nhl/research/POINTS_PP_TOI_32_CORRECTION_EXECUTION_2026-10-19.md`.
- Prior status: **VERIFIED OUTSTANDING 2026-10-19 — not applied**. A read-only
  check as `proppadia_nhl_research_login` found all 32 proposal keys in
  `nhl.skater_game_logs_raw`, each still holding its original
  `previous_accepted_minutes` value (32 original, 0 corrected, 0 other).
  The proposal is
  `artifacts/analysis/nhl/pp_toi_historical_recovery_2026-10-16/pp_toi_recovery_compatibility_differences_20261016.csv`
  (SHA-256 matches below). Prepared, not executed:
  `backend/nhl/sql/repairs/repair_nhl_pp_toi_32_duplicate_shift_intervals.sql`
  (SHA-256 `b48ccee4d4c7e2e274aa3e7f41fce5bfe171a59c0a15ec9892bcac14d22537c6`) and its rollback (SHA-256 `17a1732578eaa274eee4919507966a31f963f1b33a7c0ba400d4ed61844aad05`) are single UPDATEs that
  pass the governed executor's validator. They pin each row's legacy
  `team_id` (verified by abbreviation against the receipt-bound official
  team) and refuse the whole statement unless all 32 keys hold the exact
  expected value. `verify_nhl_pp_toi_32_duplicate_shift_intervals.sql` is
  the read-only receipt (before: original 32, corrected 0, run 2026-10-19).
  `backend/nhl/tests/test_pp_toi_32_correction_sql.py` exercises all three
  in a rollback-only test schema.
- Execution path chosen 2026-10-19 (operator declined Keychain setup):
  `backend/nhl/sql/repairs/operator_sql_editor_pp_toi_32_correction.sql`
  (SHA-256 `a7ff4909cf059d0956b09d84aa79a96445801fc02673d8d0ea471121ac025608`), pasted into the Supabase SQL editor by the operator. One
  transaction grants the correction role, `SET ROLE`s and verifies
  `current_user`, runs the reviewed UPDATE verbatim, resets and revokes, and
  verifies the revoke; any failure commits nothing. Its body was exercised
  under a stand-in role on the separate test project (rolled back). Still
  needs owner authorization; run the verify query before, keep the block's
  receipt after.
- Earlier record: the retained October 16 report says the independently
  verified 32-row proposal was not applied then and all target keys still
  held their expected original values at that check.
- Reference: `backend/nhl/research/POINTS_PP_TOI_32_CORRECTION_AND_FEATURE_REPLAY_2026-10-16.md`
  (proposal SHA-256 `4cb0e46bd9cbf1a85feab5873aa805badd74bc6df3152b27f362462fdc318631`).
- Completion: reconcile all 32 keys against current canonical values and the
  official proposal. If still outstanding, retain the exact guarded correction
  as open work for separate authorization; if already applied, retain the
  matching transaction and independent verification evidence and close it.

### P1.3 Observe protected-source NULL fills and new-row inserts in normal use

- 2026-10-22 check: all 25 daily parent receipts from 10-17 to 10-22 record
  `inserted_known_values`=0, `fillable_nulls`=0 and PP-TOI `filled_nulls`=0
  with `populated_zero_preserved`=true, and 72–432 preserved populated values
  per slate (10-20: 396 promoted, 360 preserved, run
  `nhldaily_20261021T143007254494Z_6ab45043`). No positive fill occurred,
  and none could have been proven: the protected function's return count was
  only printed, and the receipt showed `POSSIBLE_UNQUANTIFIED`;
  `unknown_before_protected_null_fill` was also dropped from the receipt.
  Fixed 2026-10-22 (`fd72a124`):
  the call now emits `NHL_PROTECTED_SOURCE_NULL_FILL_SUMMARY_V1` with
  `filled_nulls` and complete `database_row_counts`, so the child reads
  `COMMITTED` with the count or a quantified `NONE`; the unknown-before count
  is kept. Still waiting for a natural positive fill.
- 2026-10-29 check (receipts 10-23..10-29, read-only database check):
  **natural positive fill observed.** Run
  `nhldaily_20261028T152746014617Z_010151fb` (slate 10-27) recorded
  `NHL_PROTECTED_SOURCE_NULL_FILL_SUMMARY_V1` `filled_nulls`=72,
  `database_write_status`=`COMMITTED`; the promotion before it had 396 rows,
  252 preserved existing values and 144 unknown before the protected fill.
  Every other run filled 0. Staging carries no PP-TOI, so the 72 are shot
  attempts. Today, of the 396 10-27 rows, 388 equal staging, 2 are unknown in
  both, and 6 hold a populated value that staging now differs from by one
  attempt (a later NHL correction, like P2.34); the populated value was kept,
  as designed. PP-TOI fills by the separate shift-overlap filler were also
  positive (10-25: 3, 10-28: 1). Not observed: `inserted_known_values` stays
  0 in every run, because postgame reconciliation already inserts the slate's
  rows (with known values) before the daily promotion, so the daily path
  sees only existing rows. The insert half of the completion condition is
  therefore not reachable in the daily path as now ordered.
- Status: **VERIFIED COMPLETE 2026-10-29** (operator decision). The natural
  positive fill and preservation of populated values are verified (check
  above). The known-value insert half of the completion condition is dropped:
  new rows and their known values are written by postgame reconciliation's
  insert into `skater_game_logs_raw` (`run_nhl_postgame_reconciliation.py`),
  whose conflict update does not touch `shot_attempts` or `pp_toi_minutes`.
- Prior status: **OPEN** — disposable fixture tests passed new insert, NULL-fill,
  preservation, and replay assertions. The October 16 production promotion
  reported zero fills, and the October 17 receipt does not quantify positive
  fills or known-value inserts through the protected functions.
- References: `backend/nhl/research/NHL_SAFE_PROMOTION_PREVIEW_TEST_RECEIPT_2026-10-16.md`;
  `backend/nhl/sql/migrations/20261017_safe_skater_source_promotion_runbook.md`;
  October 17 daily receipt under
  `artifacts/operational/nhl/daily_runs/run_id=nhldaily_20261017T183423404733Z_4ab6390a/`.
- Completion: a normal authorized production run records positive protected
  NULL-fill and new-row INSERT counts, verifies official source values and
  preserved populated values, and retains the function summary and run receipt.

### P1.4 Retire plaintext database passwords left in local files and git history

- 2026-10-19 check (names and login roles only, no values): `backend/.env`
  still holds the production owner login (`postgres`) in both
  `SUPABASE_DB_URL` and `DATABASE_URL`, and the separate test project's owner
  login in `NHL_PP_TOI_TEST_DSN`. Restricted logins cover NHL research,
  ingestion, and operations and MLB research and ingestion. Whether the
  production owner entries are still needed (MLB callers may use them) is
  the operator's decision.
- 2026-10-29 check (names, login roles and project match only, no values):
  the note above is stale. `backend/.env` no longer has `SUPABASE_DB_URL`,
  `DATABASE_URL`, `DB` or `PG*`; `NHL_OWNER_LOGIN_GUARD` is enforced with no
  owner login in an application alias (P1.5). URL-valued entries:
  `NHL_RESEARCH_DATABASE_URL`, `NHL_INGEST_DATABASE_URL`,
  `NHL_OPERATIONS_DATABASE_URL`, `MLB_INGEST_DATABASE_URL`,
  `MLB_MONEYLINE_AUDIT_DATABASE_URL` (`proppadia_mlb_research_login`), and
  `NHL_PP_TOI_TEST_DSN`, the only owner (`postgres`) login, which points at
  the separate test project, not production. Each restricted login has its
  own password (none is the production owner password) and connected
  2026-10-29 as its intended non-superuser role. Remaining P1.4 work is only
  the old-log cleanup below.

- Status: **VERIFIED COMPLETE 2026-10-29 — do not repeat.** Operator
  confirmed 2026-10-29 that the current Supabase owner password is new, so
  `fccfbe` and `a86adf` are both retired. Operator decision: **git history is
  left as is**; the retired `fccfbe` in public history (`nohup.out`, commit
  `095f20fb`, removed in `876a8d54`) is not a live secret and needs no
  rewrite. Future credential audits that find either fingerprint in history
  or old artifacts should note it as retired and take no action. 2026-10-29: both retired owner passwords
  (`a86adf`, `fccfbe`) were replaced with `***` in place in the 160 affected
  `nhl daily run logs/` files and the Sep 25 `parent_receipt.json`
  (2,041 replacements; files kept). A rescan of every token in the 273 files
  in those places found neither fingerprint; the receipt is still valid JSON.
  The Sep 25 run's `SHA256SUMS` was left unchanged, so its
  `parent_receipt.json` entry no longer matches; the before/after hash of
  every redacted file is in
  `artifacts/ops/nhl_p1_4_password_redaction/2026-10-29/redaction_record.json`
  (git-ignored, with its own `SHA256SUMS`). Already gone before this:
  `backend/nhl/range_runner.log`, `nohup.out`, and the `/private/tmp`
  `.env.before` backups. The other 110 daily logs carry only a 3-character
  masked value, and the two `backend/_legacy/` archive scripts carry
  placeholders.
- Prior status: **OPEN — code path closed; cleanup and rotation confirmation are
  the operator's decision**. Commit `c4164d4b` moves any password in a `psql`
  DSN into the child's `PGPASSWORD` in every mode and adds a final receipt
  redaction pass, so new logs and receipts cannot carry a password.
- Findings (2026-10-18, fingerprints only, no values printed): two distinct
  real passwords. Fingerprint `fccfbe` is in `backend/nhl/range_runner.log`,
  the Dec 2025–Jan 2026 files in `nhl daily run logs/`, and `nohup.out` in
  public-repo history (commit `095f20fb`, removed in `876a8d54`). Fingerprint
  `a86adf` is in the Jan–Feb 2026 daily logs, the Sep 25 receipt
  `run_id=nhldaily_20260925T181852Z_postfixrefresh_28f2f1de`, and the Sep 9
  `.env.before` backups under `/private/tmp/proppadia_nhl_isolation_*`. The
  tracked legacy `test_db_connection.py` holds only a placeholder.
- Completion: confirm the current `backend/.env` password fingerprint matches
  neither value; then delete or redact the 160 affected daily logs,
  `range_runner.log`, and the Sep 25 receipt. Rewriting git history is
  optional once `fccfbe` is confirmed retired.
- Not changed: `backend/nhl/scripts/run_nhl_september19_independent_lane_predictions.py`
  (one-off, dated) still passes its DSN on argv.

### P1.5 Keep the production owner login out of application environments

- Status: **VERIFIED COMPLETE 2026-10-20.** Every completion condition holds:
  - The production owner login is gone from `backend/.env`, Render (env vars
    and the service-role secret file), all local backups, and the macOS Trash.
    The only owner-role value left is the separate test project's
    `NHL_PP_TOI_TEST_DSN`.
  - The owner password was rotated on 2026-10-19, and owner work goes through
    the Supabase SQL editor.
  - The owner-login guard is enforced and every NHL daily receipt since
    records it (`owner_login_guard=ENFORCED`, `child_owner_logins=STRIPPED`).
  - Runs completed without the owner login: NHL daily 10-19 23:22Z
    (`READY`), NHL morning orchestration 10-20 14:30Z (`READY`), MLB refresh
    run 97, and the hosted API on `proppadia_api_login`
    (`db_route=API_LOGIN`).
  - The 10-20 13:58Z failure was the unrelated schedule-hash defect (P2.23).
  - MLB readers that lost access softly were routed and granted (MLB P2.2);
    their first natural run is tracked there.
- 2026-10-19 step 8 (hosted API, missed by steps 1–7): the owner rotation
  broke `/api/nhl/ping-db` on Render, which still used the owner login. The
  API's NHL writes are INSERT, DELETE, and UPDATE (`status`, `outcome`,
  `updated_at`) on `nhl.user_props`, plus `CREATE ... IF NOT EXISTS` DDL. On
  the new API login the DDL is skipped.
  - A dedicated `proppadia_api_login` route (`PROPPADIA_API_DATABASE_URL`)
    and its grant SQL are prepared but not applied:
    `docs/operations/hosted_api_database_access_inventory_2026-10-19.md`.
  - Open: the operator applies the SQL, changes Render, and pushes; then the
    live checks.
  - Deferred: `props/delete` deletes by `id` alone when no `user_id` is sent,
    and GET `props/history?user_id=` writes grading results.
- Plan, owners, and operator decisions:
  `docs/contracts/database_write_isolation_plan.md`, "Owner-credential
  isolation plan (2026-10-19)". Code steps 1, 2, and 7 are NHL work; step 3 is
  MLB (MLB backlog P2.2). Removing the login, deleting copies, and rotating
  the password are operator steps.
- Completion: no NHL or MLB process or stored file can use the production
  owner login; owner work goes through the Supabase SQL editor; the password
  is rotated; a preflight check stops it returning.

## Priority 2: Operational Verification and Historical Integrity

### P2.1 Diagnose the October 17 SOG integrity exit status 2

- Status: **RESOLVED — bounded diagnostic-scope defect corrected**. The parent
  receipt retains the child exit code but not stdout/stderr. A restricted,
  read-only reproduction identified the fatal check: the report compared every
  historical slate feature pair with prediction coverage, including games
  excluded by the run's pregame cutoff. It found 44 missing pairs, all in
  already-started games `2026020121` (43) and `2026020130` (1). Both start
  before the retained `2026-10-17T23:28:49Z` feature cutoff. Passing the
  existing eligible game IDs to this diagnostic makes its completeness check
  match the SOG scoring population; it does not change scoring or feature
  qualification. The corrected restricted read returned 181 eligible pairs
  and zero missing predictions. The prior-day total-TOI check was 72/72
  populated, with zero null, zero, sub-minute, over-35-minute, or negative
  observations.
- References: `artifacts/operational/nhl/daily_runs/run_id=nhldaily_20261017T232609902832Z_68bc386f/parent_receipt.json`;
  `docs/nhl/sog_integrity_warning_resolution_2026-10-18.md`;
  `backend/nhl/scripts/sog_integrity_report.py` and
  `backend/nhl/cli.py`.
- Next natural-run verification: confirm the child command carries the
  run's `eligible_pregame_game_ids`, reports zero missing prediction pairs
  for that scope, and remains exit 0. Keep the separate source-coverage and
  feature-quality checks active.

### P2.2 Verify the target-specific Moneyline chronology correction

- 2026-10-22 check: started-target exclusion works in natural runs
  (`started_excluded_game_ids` on the 10-17 23:29Z, 10-19 23:24Z and 10-20
  23:11Z REFRESH captures; 10-20 kept games 146–151). The
  include-for-later/exclude-for-earlier case was not observed: every 10-20
  contributing final was observed at 14:30:11Z, before every puck drop, and
  teams do not play twice in a day, so same-day finals cannot feed same-day
  targets. It needs a prior-day final qualified after an early puck drop (a
  matinee slate), and receipts do not record which finals fed which target.
  The 10-17 stop below is superseded: a 10-17 REFRESH completed.
- Status: **OPEN** — commit `cde03a47` implements per-target strict chronology.
  The October 17 Moneyline lane stopped with
  `CROSS_MARKET_FINAL_SCORE_NOT_OBSERVED_BEFORE_TARGET`, so it did not verify a
  later target using a qualifying final observed after an earlier target began.
- References: commit `cde03a47`; `docs/NHL 2026 Moneyline Authority.md`;
  `backend/nhl/cross_market_shadow/core.py` and its focused chronology tests.
- Completion: retain a subsequent valid operational receipt showing that a
  qualified final observed before a later target is included for that target
  while remaining excluded from any earlier target that had already started.

### P2.9 Enforce prior-day reconciliation before dependent NHL daily work

- Status: **CLOSED 2026-11-04 — natural evidence.** Both remaining conditions
  now hold:
  1. **FINAL_PREGAME observer acceptance:** in-window FINAL_PREGAME captures
     with complete immutable game-level evidence ran naturally on 10-20 and
     10-21 (P2.10, closed 2026-10-22).
  2. **Certificate and ordering on natural runs:** every scheduled daily on
     2026-11-04 recorded `prior_day_learning.prior_slate_date` 2026-11-03 with
     the certified package before its feature, prediction and odds lanes, and
     finished READY. Example: `nhldaily_20261104T134506020106Z_373dbef4`.

  The missing-Saves-card contract was settled by P2.12: in prior-learning mode
  an absent Saves card is ungradeable, and direct reconciliation still requires
  exactly one. Prior status follows.
- Prior status: **RECONCILIATION-FIRST RESTORED — focused tests and first successful natural daily ordering verified; FINAL_PREGAME observer acceptance pending**. The
  October 18 10:07 ET `EARLY` run bootstrapped today's two-game schedule, then
  prior-day reconciliation stopped because October 17 had one retained
  `REFRESH` state and no immutable `FINAL_PREGAME` cross-market state. The
  failed run's governed acquisition made no request; the local source preflight
  failed first. Morning prior-learning now has an explicit reference-only mode:
  it can record verified outcomes and grade other source-backed lanes without
  inventing Moneyline/Puck Line captures. Direct reconciliation still requires
  exactly one valid card when the active cross-market lane is required, and
  duplicate cards still block. Same-day `FINAL_PREGAME` remains independent
  from the morning run.
- Evidence: failed parent receipt
  `artifacts/operational/nhl/daily_runs/run_id=nhldaily_20261018T140710290694Z_798473fc/parent_receipt.json`;
  October 17 `REFRESH` state and activation policy; October 16 exact-one
  `FINAL_PREGAME` state with verified manifest. Regression tests cover the
  morning continuation, valid-card path, missing-card reference-only path, and
  duplicate-card rejection.
- October 18 handoff follow-up: the separate 14:54:54Z mainline observer
  failure is now attributable to the first local source predicate. Its child
  was invoked as `--authority-roster-acquisition 2026-10-17` without
  `--prior-learning`. `resolve_operational_sources()` found zero immutable
  Oct. 17 FINAL_PREGAME cross-market runs (the retained state is REFRESH),
  then `_select_cross_market_final_run()` raised
  `IMMUTABLE_CROSS_MARKET_FINAL_PREGAME_RUN_CARDINALITY:0` because the active
  regular-season lane was treated as direct reconciliation. This is a
  code-and-artifact reconstruction: the parent retained only
  `CalledProcessError ... exit status 5`, not the child's JSON stdout/stderr.
  The same invocation path differs from `postgame_learning.ensure_prior_learning()`,
  which supplies `--prior-learning` to authority acquisition and execution.
  The existing option preserves strict direct-reconciliation cardinality.
- October 18 source-contract review: `run_nhl_postgame_reconciliation` calls
  `resolve_operational_sources()` before authority-roster acquisition creates
  any official request. That resolver fully validates the local prediction
  sources as well as the canonical slate. Its exact-one Saves-card check is
  therefore a grading/source-binding dependency, not a prerequisite for
  acquiring official game outcomes. October 17 status receipts show repeated
  `SAVES_FEATURE_EXPORT_EMPTY` failures and no immutable Saves card. The Saves
  observer raises this when `export_saves_from_denali.sql` returns a
  header-only CSV. Its `base` CTE requires a slate `roster_status` row joined
  to `nhl.games` and a player ID present in `goalie_game_logs_raw`; the later
  joins are left joins. Retained offline evidence cannot distinguish which
  side of that base join left the export empty. The failure occurs before
  model publication, and is not evidence of a missing authorized starter
  article or a failed official outcome source.
- Missing-card contracts differ by lane: Points resolves an absent prospective
  card as `NOT_GRADEABLE_NO_PREDICTION`; SOG remains the canonical game spine;
  Saves resolves an absent card the same way only when the reconciler receives
  `--prior-learning`. Present cards still pass full manifest, identity,
  timestamp, and grading validation, and duplicate/corrupt cards remain
  blocking. Direct reconciliation retains exact-one requirements. The October
  18 failure occurred because mainline omitted `--prior-learning`; its local
  source preflight therefore applied direct-card semantics before official
  acquisition.
- Corrected locally: mainline passes `--prior-learning` through authority
  acquisition, local source preflight, read-only database identity preflight,
  and execution. The reconciler accepts that mode only for those governed
  stages. Before continuing, the observer verifies the immutable
  date-bound outcome certificate, compares its game set with the expected
  prior-date games, validates the preserved official source through the
  existing outcome reader, and requires a verified empty official schedule
  when no prior games are present. This does not relax daily's
  `_require_daily_prior_certificate()` gate or permit reference-only learning
  to certify incomplete outcomes.
- Corrected locally: bounded child stage, exit status, and redacted stdout/
  stderr tails are preserved in the mainline observer receipt for nonzero child
  exits and invalid child receipts. The mainline keeps its typed-source and
  read-only identity preflight sequence to preserve authority/roster
  provenance; every stage now uses the established prior-learning semantics.
  Separate follow-up question:
  should outcome-only prior learning also tolerate an absent SOG prediction
  card by resolving the canonical spine directly from the retained schedule?
  SOG is currently required and is the fallback spine authority; Oct. 17 had
  a valid SOG card, so this did not cause the incident. No prediction-source
  contract was changed in that documentation-only review.
- October 17 Saves empty-export root cause: the observer dispatches
  `nhl_prediction_only_common.observe(lane="SAVES")`, whose
  `export_lane_inputs()` runs `backend/nhl/sql/export_saves_from_denali.sql`.
  At the first failed poll (14:31:58Z), the frozen regular-season schedule had
  14 games (`2026020121`–`2026020134`), with first puck at 17:00Z. At each of
  the four polls inside the 20–75 minute FINAL_PREGAME window (15:47, 16:02,
  16:17, 16:32Z), bounded SELECT-only checks as the restricted NHL research
  role found zero slate `roster_status` identities with `asof_ts` at or before
  that poll, zero matching `nhl.players` identities, and zero goalie-history
  joins. The observer receipt confirms the feature CSV was header-only. The
  base population therefore became zero at its first required join,
  `roster_status rs JOIN nhl.games g`, before canonical player binding or the
  `goalie_game_logs_raw` membership join. This was missing, not-yet-acquired
  slate roster data at the first empty stage. There is no evidence of an
  identity conflict or of goalie-history membership being the limiting join;
  the later acquired roster contained 64 goalie identities that matched
  goalie history. The later LEFT JOINs cannot account for the zero rows.
- The daily receipts explain the source timing. Runs at 14:30:08Z and
  18:08:23Z failed `shared_prerequisites` on
  `IMMUTABLE_POINTS_FINAL_PREGAME_RUN_CARDINALITY:0`; both recorded the roster
  lane as `NOT_STARTED`. `_cmd_daily_impl()` calls `ensure_prior_learning()`
  before the current-slate roster refresh and later target-date roster
  observation. The independent 900-second Saves observer does not acquire
  rosters; it only reads the database. The first retained October 17 roster
  observation arrived at 18:36:36Z, 1h36m after first puck, and recorded 687
  unique game/player rows, 28/28 team coverage, 64 goalie rows, no conflicts
  or exclusions, and `strictly_prestart=false`. A later 18:48:12Z Saves poll
  had nonempty features but failed
  `WHOLE_SLATE_PRESTART_GATE_FAILED_PARTIAL_SLATE_FORBIDDEN`; having 41.8
  minutes until the next unstarted game did not override the whole-slate
  pre-puck rule. The pregame capture window was therefore missed before the
  data became available, and no valid immutable October 17 Saves
  FINAL_PREGAME card could be produced from then-available evidence. At the
  first 14:31 poll itself AUTO was outside the prediction window; the four
  later eligible polls failed on the empty roster-backed source.
- The separate comprehensive daily Saves lanes later produced 59 goalie
  identities/767 conditional rows and 17 identities/221 rows in their
  October 17 runs, after first puck and with started games excluded. Those
  daily outputs are not the immutable full-slate FINAL_PREGAME source and
  cannot replace it or be relabeled for grading. The October 17 slate is
  absent from the prospective Saves card population; its outcomes cannot be
  scored against a prediction that was never durably captured. Do not
  reconstruct a card.
- The same `SAVES_FEATURE_EXPORT_EMPTY` receipt occurred 48 times across 11
  slate dates from September 22 through October 18. Immutable Saves
  FINAL_PREGAME run directories exist for the affected dates through October
  16, indicating those early empty exports later recovered before their
  capture windows. October 17 has no card; October 18 had six such failures
  through 15:25Z and no card in the retained tree at inspection. The retained
  historical evidence does not establish that every earlier date emptied at
  the same join stage; the exact zero-roster chronology above is confirmed
  for October 17.
- Superseded roster-first proposal: make the existing governed
  current-slate roster observation and canonical identity import available
  before the Saves pregame window, independently of a prior-day learning
- `142b2619` moved current-slate schedule and roster acquisition ahead of prior
  learning to protect the early-start roster window. Under the governing
  reconciliation-first decision, that ordering is incorrect: a failed prior
  day must stop before those current-slate source operations, even if a
  pregame opportunity is missed. The daily graph now reconciles first, then
  imports and validates the current schedule, then runs the existing roster
  child once. The redundant `import_roster_today.py` acquisition removed by
  `142b2619` remains removed; no duplicate provider fetch is restored.
- Removed the adjacent current-slate `import_roster_today.py` invocation that
  set both `SKIP_ROSTER_STATUS=1` and `SKIP_PLAYERS=1`. That path still fetched
  every slate team but performed neither identity nor roster-status writes;
  the governed refresh child already performs official source acquisition,
  canonical player normalization, immutable observation persistence, and its
  player/roster-status writes in one transaction. This removes a redundant
  provider acquisition from the current-slate stage without changing the
  separate full-league roster refresh.
- The governed `refresh_players_and_roster_today.py` child remains the single
  current-slate roster acquisition and retains official source provenance,
  canonical identity normalization, immutable observation evidence, and
  explicit reuse with `NHL_FETCH_DISABLE=1`. It now runs after certification.
  No current roster evidence is written when prior-day reconciliation fails.
- Remaining: validate the new package certificate and ordering on a natural
  run; early-start slates may miss current roster and pregame opportunities
  when prior reconciliation fails. That is an accepted consequence. The
  separate missing-Saves prediction-card contract remains unresolved; it must
  not be disguised as successful grading or outcome certification.

- Reconciliation-first integrity review (October 18): the governing contract
  requires a completed, date-bound reconciliation package before prior-day
  information enters subsequent learning, feature generation, prediction,
  evaluation, or training. A valid package is not established by official
  scores alone or by a successful daily exit: the package manifest and hashes,
  completion marker, summary date/status, official source records, canonical
  identities, and exact admitted-game/outcome coverage must validate. The
  mainline `load_official_outcomes()` path performs these source and game-set
  checks before market capture. `ensure_prior_learning()` verifies an existing
  package, but callers must also require `official_outcomes_status == FINAL`
  and exact expected-game coverage before using it as a downstream checkpoint.
- Confirmed and corrected daily integrity gap: prior to this correction,
  `_cmd_daily_impl()` accepted `NOT_FINAL` and
  `NO_PACKAGE` from `ensure_prior_learning()` and proceeds into full-league
  roster refresh, prior-date raw-log seeding/promotion, SOG evaluation, feature
  export, and prediction scoring. The regression
  `test_daily_morning_passes_not_final_prior_status_and_reaches_roster_stage`
  encodes that continuation. In particular, a `NOT_FINAL` result means there
  is no completed package certifying that date; subsequent learning and
  prediction work must stop. The former continuation regression has been
  replaced by a block-before-schedule check. `NO_PRIOR_GAMES` is a valid exception only when a
  date-bound retained schedule has been verified and is genuinely empty.
  `run_nhl_morning_orchestration.py` treated a successful morning child as
  history readiness, masking the missing certificate upstream. Daily now
  blocks those statuses before current-slate schedule acquisition.
- Confirmed and corrected independent-observer gap: the 900-second mainline wrapper invokes
  SOG, Points, and Saves observers before `observe()`. The mainline observer's
  own prior-outcome gate remains before its history export, phase decision,
  and any paid odds request. The three prop observers, however, read strict-
  prior raw game logs and can publish independently without a verified
  reconciliation checkpoint. The Points/Saves common observer validates the
  current slate and roster and runs its lane SQL export, but it does not bind
  historical rows to a completed package. The SOG observer reads finalized
  `skater_game_logs_raw` rows before the cutoff and likewise has no package
  gate. Its prediction snapshots retain aggregate features, not contributing
  game IDs or a reconciliation-package identity. All three publication entry
  points now perform a read-only prior-date certificate check before history
  feature export; a failed check writes an explicit WARN-only status and no
  prediction. The child records the certificate path, manifest hash, and game
  IDs when valid.
- Evaluation has the same dependency boundary: daily invokes
  `evaluate_sog_predictions.py` after `ensure_prior_learning()`, but the daily
  `NOT_FINAL` continuation permits it to read raw-log truth without a package
  certificate. Daily now requires and embeds the verified certificate before
  reaching SOG evaluation. `points_hgb_shadow.grade_prior_hgb_capture` verifies a
  reconciliation package. The inspected NHL LaunchAgents are the mainline
  900-second observer and morning orchestration; no NHL model-training
  LaunchAgent was found. The offline Moneyline challenger fitter verifies
  pinned source hashes, which establishes source identity but does not by
  itself certify reconciliation status.
- October 17–18 evidence: the Oct. 16 reconciliation package completed at
  2026-10-17 18:34:41Z. An Oct. 17 SOG FINAL_PREGAME card was captured at
  15:47:20Z, before that package completed; its snapshot has aggregate
  historical features without row-level source IDs, so it proves an
  uncertified prediction was produced but cannot establish whether a
  particular uncertified game row changed a feature value. An Oct. 18 SOG
  MIDDAY card was captured at 16:10:14Z while the Oct. 17 package was absent.
  Oct. 18 Points and Saves observers failed with empty feature exports, and
  mainline failed at its prior-day gate before odds or capture. Two Oct. 18
  daily receipts failed immutable-cardinality preflight before DB requests,
  feature writes, or predictions. No Oct. 17 reconciliation package is
  retained. Thus the evidence establishes an unprotected SOG publication path,
  not a specific contaminated raw row or a successful model-training event.
- Recent-change classification: `1553e365` is a mode-scoped exception for a
  missing active cross-market prediction source; it does not certify outcomes
  by itself. Direct reconciliation keeps exact-one validation, and present
  cards still undergo integrity checks. Its current prior-learning path still
  requires the Saves card, so the exception does not permit the Oct. 17
  handoff. This is a legitimate missing-prediction exception only if outcome
  certification is kept distinct from lane grading. `65b09546` removes
  unrelated prop readiness from the mainline gate and preserves the mainline's
  own official-outcome check; this correction adds the same read-only
  certificate requirement to the independently dispatched props. `142b2619`
  moved schedule and roster acquisition before prior learning; that sequencing
  is reversed while retaining its useful removal of a redundant roster fetch.
  `3c934768` adds parent
  receipt links to child status evidence and changes visibility only.
- The missing-Saves contract remains distinct from official-outcome integrity.
  A missing required Saves capture must remain visible and block Saves grading;
  it should not prevent independently validating and certifying official game
  outcomes. Points has an explicit absent-card `NOT_GRADEABLE_NO_PREDICTION`
  path. SOG's card currently supplies a canonical game spine; when absent,
  outcome-only reconciliation may use a separately verified retained schedule
  spine, but must leave SOG grading unavailable. Missing required lane
  evidence cannot be reported as a completed grade. Duplicate, corrupt, or
  invalid present cards remain blocking in every mode. Existing source
  handoff and missing-Saves items above still require a contract-preserving
  implementation; do not infer a grade from absent prediction evidence.
- Implemented correction: the daily graph now performs database connectivity,
  prior-date official outcome acquisition/reconciliation/certification,
  current-date schedule validation, current-slate roster capture, then all
  history-dependent evaluation, feature, and prediction work. A shared
  read-only certificate validator checks package hashes, completion/date,
  exact admitted/outcome game-set equality, official source labels/timestamps,
  FINAL states, and scores. No-package continuation is limited to a validated
  empty official schedule with matching date-bound health and raw-response
  hash. NOT_FINAL, NO_PACKAGE, incomplete/non-final outcomes, corrupt
  artifacts, wrong dates, and game-set mismatches stop before schedule or
  roster acquisition. The existing one-child governed roster path remains;
  duplicate roster fetching was not restored.
- The morning orchestration now invokes the same `daily --morning-only` path
  immediately after database connectivity. It no longer imports the current
  schedule before that command. It reads date-bound schedule health and exports
  the canonical spine only after daily reconciliation, schedule, roster, and
  history preparation succeed.
- The Points/Saves common observer and standalone SOG observer use the shared
  read-only prior-day certificate gate and require a verified current-slate
  schedule plus the complete, strictly prestart immutable roster observation
  before exporting features. The mainline observer retains its existing
  official-outcome validator and now requires that roster observation before
  history export, phase selection, and odds access. No observer starts
  duplicate acquisition; independent poll timing waits for the same governed
  daily roster artifact.
- Actual warm-up ownership: `pmset -g sched` reports a repeating 05:27 daily
  `wakepoweron`; no NHL stir/warm-up executable or LaunchAgent was found. This
  OS wake event itself invokes no NHL code and writes no NHL/database state.
  Both NHL LaunchAgents are loaded and enabled, and installed plists match the
  checked-in files. The mainline agent has `RunAtLoad` and a 900-second
  interval; the morning agent runs at 07:30 local. The wake can start a poll
  before the morning agent. Its purpose is early host and network
  responsiveness ahead of scheduled automation; no separate NHL stir process
  or LaunchAgent is identified, and wake itself invokes no NHL code or writes
  NHL analytical state. The new certificate and roster gates prevent a
  pre-morning poll from publishing predictions before prior certification and
  current-slate roster prerequisites are complete.
  No scheduler or power configuration was changed.
- Required focused coverage: package complete and exact-game-set acceptance;
  NOT_FINAL, NO_PACKAGE, incomplete/non-final outcome, corrupt/hash-mismatched
  package, and missing/extra outcome rows block before log promotion/evaluation/
  features/scoring; verified no-prior-games is accepted only for an empty
  date-bound schedule; current roster acquisition still completes before the
  checkpoint; each prop observer blocks publication when its prior certificate
  is absent and preserves status evidence; missing Points/Saves/SOG cards
  separate outcome certification from that lane's grade; duplicate/corrupt
  present cards remain failures; SOG evaluation excludes any uncertified
  outcome rows. Implemented focused tests cover certificate acceptance,
  missing/non-final/incomplete/corrupt/wrong-date/partial package failures,
  verified empty schedule, daily ordering and blocking, observer blocking, and
  valid-package prediction publication. Verification: 147 tests and 21
  subtests passed across the focused suites; `bash -n bin/nhl_ops.sh` and
  `git diff --check` passed. The retained Oct. 16 package validates as
  `CERTIFIED_FINAL` with its two admitted/outcome game IDs. No production run
  or live scheduler/power change was performed. Natural-run acceptance requires parent and child receipts to
  show the exact prior-date package ID/hash, FINAL status, and admitted game
  set before any dependent stage starts, with explicit blocking status on an
  invalid or absent certificate. Confirm independent current-slate roster
  acquisition can still finish. Verify each lane's prediction and evaluation
  lineage against the same certified outcome set; no missing card is
  synthesized.

- October 18 operational readiness check after `79ef060c`: the implemented
  validator accepts October 16 as `CERTIFIED_FINAL` (two games,
  `2026020119`, `2026020120`) and rejects October 17 because no reconciliation
  package or verified empty-schedule evidence exists. Retained October 17
  schedule health reports 14 games, so `NO_PRIOR_GAMES` is not applicable.
  No October 17 request-run or reconciliation package is retained. October 18
  is the current slate, with two future games in its retained schedule; lack
  of an October 18 outcome package is not yet a prior-day failure.
- The exact first expected blocker for the next October 18 daily run is
  October 17 prior-learning source resolution: the governed prior-learning
  mode allows an absent active cross-market card and permits missing Points
  predictions as `NOT_GRADEABLE_NO_PREDICTION`, but
  `_resolve_prop_prediction_source()` still requires exactly one Saves card
  and raises `IMMUTABLE_SAVES_FINAL_PREGAME_RUN_CARDINALITY:0`. October 17
  retained Saves observer evidence has repeated `SAVES_FEATURE_EXPORT_EMPTY`
  failures and no immutable FINAL_PREGAME Saves card. This is missing
  prediction evidence, not proof that official outcomes do not exist. The
  current resolver fails before official acquisition can create a
  reconciliation package; no October 17 official outcome acquisition is
  retained. A prior-learning-specific absent-Saves/ungraded state is therefore
  a confirmed contract gap. Keep direct reconciliation strict; permit
  outcome-only certification only after official source completeness and game
  coverage validate, while leaving Saves grading explicitly unavailable.
- Post-`79ef060c` October 18 observer receipts at 16:55:28Z show SOG, Points,
  and Saves all `FAILED_WARN_ONLY` with
  `PRIOR_DAY_RECONCILIATION_CERTIFICATE_REQUIRED:PRIOR_DATE_EMPTY_SCHEDULE_CERTIFICATE_INVALID`,
  zero market requests, and no paid credits. This confirms observers stop at
  the missing October 17 certificate. The two retained October 18 daily parent
  receipts predate `79ef060c`; they failed on roster-source cardinality and do
  not verify the corrected daily gate. A post-correction daily result remains
  unobserved.
- Current readiness supersedes the earlier October 18 blocker assessment:
  run `nhldaily_20261018T183659295070Z_49d62ee8` reused the valid October 17
  14-game certificate and completed schedule, current-slate roster, feature,
  prediction, and odds stages in the established order. The 18:42 natural
  observer poll accepted the same certificate and verified roster, then
  selected MIDDAY; player-prop lanes were outside their prediction windows.
  See P2.15 for evidence. No FINAL_PREGAME observer capture has yet been
  verified, so the remaining acceptance is a natural in-window poll with
  complete immutable game-level evidence. The absent historical Saves card
  remains ungraded; it did not block official outcome certification.

### P2.10 Repair mainline FINAL_PREGAME observer readiness

- Status: **CLOSED 2026-10-22 — natural evidence**: 10-20 and 10-21 each have exactly one FINAL_PREGAME state (`a4e98cf9…` 11/11 games, `40d12a26…` 2/2), both manifest-valid with `RUN_COMPLETE.json`, and the next morning's certificate grades from them. Original finding follows.
  October 17 had 95 active LaunchAgent polls, all blocked as
  `NOOP_MORNING_NOT_READY` with zero paid calls. The live observer's daily
  receipt gate required unrelated SOG, Points, and Saves outputs even though
  mainline capture reads its own schedule and official score/history evidence.
- Evidence: `docs/nhl/final_pregame_capture_root_cause_2026-10-18.md`;
  `backend/nhl/scripts/run_nhl_mainline_cross_market_capture_warn_only.py`;
  October 17 observer status receipts and daily parent receipts under
  `artifacts/operational/nhl/`.
- The runtime now delegates readiness to the existing source-bound observer
  checks instead of requiring the daily receipt. The Oct. 17 bounded warning
  was the nonblocking SOG-integrity diagnostic; `REUSED_VALID_PACKAGE` is
  validated through the official source package reader. Neither status is a
  runtime mainline authority. Direct reconciliation's exact-one
  FINAL_PREGAME requirement is unchanged. No Oct. 17 capture was created or
  relabeled.
- Natural verification: loaded LaunchAgent `gui/501` points to this checkout,
  the checked-in and installed plists match, and its 14:54:54Z invocation
  recorded the corrected script SHA-256. Receipt
  `artifacts/operational/nhl/cross_market_shadow/orchestration_status/2026-10-18/capture_20261018T145454.174832Z_6bd3c389bd16406d83db1b3c20e85ee6.json`
  is `FAILED_WARN_ONLY` with zero odds calls. It failed in
  `ensure_prior_day_official_outcomes()` when the established
  `run_nhl_postgame_reconciliation --authority-roster-acquisition 2026-10-17`
  child returned exit 5. The precise first failing predicate is documented
  above under P2.9; no child stdout/stderr or status receipt was retained, so
  the exact emitted diagnostic is reconstructed from the child invocation,
  deterministic validation order, and retained Oct. 17 source tree. The
  cross-market outcome package for Oct. 17 is absent. This is a source
  handoff failure, not the removed daily-readiness gate. The matching
  independent POINTS and SAVES observer statuses were `FAILED_WARN_ONLY` and
  SOG was `NOOP_OUTSIDE_WINDOW`; mainline `observe()` still ran, confirming
  those lane results did not block it. The Oct. 18 comprehensive daily runs
  had stopped in shared prerequisites before their prediction lanes started.
- The retained Oct. 18 canonical schedule has two games, starting at 22:00Z
  and 00:00Z. At the observer timestamp the first start was about 425 minutes
  away, so AUTO would select `MIDDAY`; however, the source failure occurred
  before schedule export and phase selection. No Oct. 18 capture state or
  paid-attempt claim was created. Exact-one FINAL_PREGAME package lineage,
  eligible-game coverage, prediction identities, quote chronology, and
  manifest validation therefore remain unverified.
- Remaining: resolve the missing prior-day official-outcome handoff under its
  existing governance, then inspect a later ordinary observer receipt and
  verify phase, exactly one immutable final package when in-window, eligible
  games, prediction and odds provenance, and package manifest. Do not rerun
  manually or relax the direct reconciliation cardinality rule.
- Verification: 96 focused observer, source-integrity, timing, immutable
  capture, prediction-only, and reconciliation-learning tests passed; the
  separate exact-one-final-card prior-learning test set passed (5 tests).

### P2.11 Link independent player-prop observer outcomes from the mainline receipt

- Status: **CLOSED 2026-10-22 — natural evidence**: all 254 mainline receipts from 10-20 to 10-22 carry POINTS, SAVES and SOG statuses with receipt paths under `NHL_PLAYER_PROP_OBSERVER_LINKS_V1`. Original finding follows.
  The 900-second LaunchAgent still invokes Points, Saves, and SOG observers
  before mainline capture. The parent receipt now records each child status
  and receipt path under `player_prop_observers`, using schema
  `NHL_PLAYER_PROP_OBSERVER_LINKS_V1`. Child status JSON remains authoritative;
  the parent records only the status and path. Exceptions before child receipt
  creation become `FAILED_BEFORE_RECEIPT` with bounded, redacted error text;
  unreadable child receipts are marked `CHILD_RECEIPT_UNREADABLE`. These
  records do not gate or alter mainline readiness, paid-market flow, or lane
  scheduling. October 18 evidence remains Points/Saves
  `FAILED_WARN_ONLY` (`*_FEATURE_EXPORT_EMPTY`) and SOG `NOOP_OUTSIDE_WINDOW`.
- This does not bypass or weaken the separate readiness owners. It closes the
  receipt discoverability gap without making mainline capture readiness depend
  on player-prop success. Remaining operational verification is to inspect a
  later ordinary mainline receipt and confirm all three statuses and paths are
  present for that run.
- Evidence: `backend/nhl/scripts/run_nhl_mainline_cross_market_capture_warn_only.py`;
  `backend/nhl/scripts/nhl_prediction_only_common.py`;
  `backend/nhl/scripts/run_nhl_sog_prediction_only_warn_only.py`;
  `backend/tests/test_nhl_cross_market_daily_readiness.py` (12 passed);
  October 18 receipts under `artifacts/operational/nhl/{points_prediction_only,saves_prediction_only,sog_prediction_only}/status/2026-10-18/`
  and `artifacts/operational/nhl/cross_market_shadow/orchestration_status/2026-10-18/`.

### P2.12 Preserve eligible Points and Saves games on staggered slates

- Status: **IMPLEMENTED — partially verified 2026-10-22**: on 10-20 the Points/Saves observers ran with games partly started (6/5, 4/7, 3/8, 1/10 eligible/excluded) without a whole-slate refusal, but returned NOOP_ALREADY_CAPTURED because the 21:50Z FINAL_PREGAME package already covered all 11 games, so no package has yet been published with started games excluded. The NOOP status cites the package's empty `game_exclusions.csv` rather than its own exclusions (minor). Original finding follows.
  Points and Saves no longer reject a whole slate merely because one game has
  started. Each retains the full canonical schedule spine and publishes rows
  only for games still pregame at both observation and durable publication.
  `game_exclusions.csv`, player/input exclusion surfaces, and observer status
  evidence identify omitted games and reasons. Points ladder coherence and
  Saves conditional-on-start semantics remain unchanged. The complete,
  verified prestart roster observation and certified prior-day history remain
  mandatory; this correction does not make an incomplete roster package
  acceptable. If no prediction rows qualify, the observer records an explicit
  no-op/failure and creates no prediction card.
- Reconciliation recomputes the eligible game set from the retained canonical
  schedule and observation timestamp, verifies coverage hashes and exclusions,
  and grades only immutable `(game_id, player_id/goalie_id)` keys. Missing rows
  remain ungradeable/unpredicted. In prior-learning mode only, an absent Saves
  card is now explicitly ungradeable, matching Points; direct reconciliation
  still requires exactly one Saves card. Duplicate and corrupt present cards
  remain blocking.
- Evidence: `backend/nhl/prediction_only/core.py`,
  `backend/nhl/scripts/nhl_prediction_only_common.py`,
  `backend/nhl/postgame_reconcile/core.py`,
  `backend/tests/test_nhl_prediction_only_entry_points_v1.py`, and
  `backend/tests/test_nhl_postgame_reconciliation_v1.py`. Focused offline
  verification: 83 passed and 6 subtests passed across those tests plus the
  observer reconciliation-gate and certificate suites. Still pending: inspect
  a naturally scheduled partial-slate observer package and a later prior-day
  reconciliation receipt; no live execution was performed for this correction.

### P2.13 Resolve NHL roster coverage and Points ladder batch-scope gaps

- Status: **IMPLEMENTED LOCALLY — ladder part fixed 2026-10-22; per-game
  roster coverage implemented 2026-10-22 (see the roster subsection below);
  natural-run evidence pending**. Partial coverage is not a correction for
  the confirmed timing incidents (P2.15) and is never written for blocked or
  late acquisition. Original finding follows.
  The immutable roster writer requires every scheduled team's response and
  normalized coverage from both teams in every canonical game, with no
  natural-key conflict or divergent repeated team snapshots. The reuse and
  observer validators require that complete slate-level package. Thus one
  missing team's/game's response prevents Points and Saves from using valid
  roster evidence for unrelated games. Package hashes, date/game-set binding,
  completion marker, and strict prestart timing are separate integrity checks
  and must remain fail-closed. A missing roster package, empty schedule, and
  corrupt/wrong-date package have distinct states; an empty roster response is
  not accepted as coverage. There is no maximum observation-age threshold
  beyond same-slate binding and prestart timing.
- A verified partial package could safely support only games with valid
  identities and both teams represented, but the current writer, transaction,
  and downstream observer contract do not support per-game package binding.
  Design an explicit partial-coverage state and preserve hashes, source
  provenance, exclusions, schedule identity, and per-game completeness before
  implementation. Do not relax the existing full-slate validator in place.
- Frozen Phoenix Points constructs three separately modeled binary
  thresholds, retains raw probabilities, and projects them to a monotone
  ladder. Its prediction-only publisher has player-game exclusion surfaces,
  but `construct_coherent_ladders()` raises before those exclusions for an
  incomplete, duplicate, non-finite, or out-of-range player-game ladder;
  this can fail otherwise valid batch rows. HGB Points derives all thresholds
  from one Poisson count expectation and validates ladder cardinality/order;
  its capture also fails as a whole if coherence fails. Preserve model and
  qualification rules; determine the smallest identity-scoped failure
  contract and add regression coverage before any code change.
- **Ladder part fixed 2026-10-22 (operator-approved).** Neither failure had
  occurred in retained artifacts.
  - Phoenix: `partition_coherent_ladders` (same projection; an incomplete,
    duplicate-line, non-finite or out-of-range player-game is returned as an
    exclusion) is used by the prediction-only publisher, which records it in
    `prediction_exclusions.csv` as `EXCLUDED_INVALID_LADDER` and publishes the
    rest. `construct_coherent_ladders` still fails the whole batch for the
    frozen shadow and research callers. The daily Phoenix lane outputs raw
    per-line probabilities and never failed on one player.
  - HGB: `partition_valid_hgb_predictions` excludes a player-game with a
    non-finite, out-of-range or crossing ladder; the capture keeps every
    identity in `features.csv`, writes only valid rows to `predictions.csv`,
    records `player_exclusions`, and the replay must reproduce them. The
    production artifact accepts only those recorded gaps and leaves them out of
    the graded rows; game coverage and the Phoenix control check still use every
    identity. The HGB scorer (part of each capture's model identity) is
    unchanged, and the promotion gate still reads READY.
  - Verification: fixture tests in `test_nhl_points_ladder_coherence.py`,
    `test_nhl_prediction_only_entry_points_v1.py`,
    `test_points_hgb_mixed_start_production.py` and an end-to-end capture test
    in `test_nhl_points_hgb_shadow.py`; the 10-20 and 10-21 production HGB
    artifacts rebuild byte-identical; the read-only replay of 10-20 to 10-22 is
    unchanged.
- Evidence: `backend/nhl/daily_capture.py` roster package writer,
  `backend/nhl/daily_orchestration.py` reuse validator,
  `backend/nhl/reconciliation_certificate.py` slate observer gate,
  `backend/nhl/points_shadow/core.py` Phoenix projection,
  `backend/nhl/prediction_only/core.py` prediction exclusion stage, and
  `backend/nhl/points_hgb_shadow.py` HGB capture validation. These findings
  confirm operational scope limitations; no acquisition or model behavior was
  changed.

#### P2.13 roster part — per-game coverage (designed and approved 2026-10-22, implemented 2026-10-22)

- Status: **IMPLEMENTED LOCALLY — natural-run evidence pending**. Commits
  `bf1d5c1c` (writer, validator, gate), `694897c1` (roster child, daily
  lanes), `84bd7bea` (observers), `80894899` (grading), plus the contract
  docs commit. The operating contract is the comprehensive capture contract's
  "Per-game roster coverage" section. Differences from the design below:
  the daily `roster` lane reuses the existing warning status
  `COMPLETE_WITH_BOUNDED_LIMITS` (reason `ROSTER_PARTIAL_GAME_COVERAGE`)
  instead of a new `COMPLETE_PARTIAL_COVERAGE`; the request journal gained
  `OfficialTransportExhausted` (a `RuntimeError` subclass) so the roster
  child can tell exhausted transport from integrity errors; daily HGB Points
  restricts itself through the Phoenix rows and is blocked on a partial
  slate when Phoenix is unavailable; Points/Saves packages keep
  `eligible_game_ids` time-based and record roster exclusions in
  `game_exclusions.csv`, which reconciliation accepts only with the exact
  reason the package's roster evidence names. Verification: 34 new fixture
  tests plus one end-to-end publish→reconcile test; the full NHL suites
  (1,224 tests) pass; all 104 retained V1 roster packages re-verify
  unchanged through the new dispatcher. No production command, provider
  request or database write was run.
- Natural-run acceptance (open): no team-level roster failure has occurred
  yet. When one does, confirm the partial package, the excluded games in the
  daily receipt and observer receipts, covered-game predictions, and that
  reconciliation grades only covered games.
- Original design (2026-10-22):
- Current behavior (inspected, not assumed): `write_roster_observation`
  (`daily_capture.py`) raises `ROSTER_OBSERVATION_INCOMPLETE_OR_CONFLICTING`
  before writing anything, so one bad team leaves no package at all. The
  roster child then fails before any DML (no player/roster rows for the
  slate), and every observer sees a missing package and reports
  `ROSTER_NOT_READY` on every poll. Missing teams arise when both
  `/roster/{team}/current` and the season path 404 or the response has no
  players (`fetch_roster` returns `[]`); a transport failure after ordinary
  retries also drops the team, or aborts the child when the request journal
  is required. All 104 retained packages (2026-09-24 to 2026-10-22) are
  `NHL_ROSTER_RESEARCH_OBSERVATION_V1`, complete, with no missing teams or
  exclusions, and no failed staging directory is retained, so this remains
  a scope limitation, not an observed incident.
- Existing logic reused, not replaced: the writer's normalization, conflict
  and divergent-snapshot detection, manifest/`verify_package`, and
  create-only staging; `verify_roster_observation_reuse` stays the
  full-slate validator, unchanged; observers' existing per-game
  `game_exclusions` surface (Points/Saves, `NHL_GAME_LEVEL_PREGAME_COVERAGE_V1`)
  and per-row pregame checks from P2.24 A. No roster partial-coverage logic
  exists: code and `git log -S` hits for `PARTIAL_COVERAGE` / `covered_game`
  in `backend/nhl` concern odds/quote coverage and research reports only.
- Package format: a complete slate still writes the V1 package exactly as
  today (same files, fields, marker). Only when some, but not all, games are
  usable does the writer create a separate schema,
  `NHL_ROSTER_PARTIAL_COVERAGE_OBSERVATION_V1`, with marker status
  `PARTIAL_COVERAGE_COMPLETE` and `complete_per_game_coverage=false`, so the
  unchanged full validator rejects it by construction. It keeps every V1
  field and file (all raw responses, conflicts, hashes, schedule binding to
  the full canonical game set and hash, observation time,
  `strictly_prestart`) and adds:
  - `roster_game_coverage.csv` (manifest-bound): one row per canonical game
    with `game_id`, both teams, `coverage` (`COVERED`/`EXCLUDED`) and a
    per-team reason: `TEAM_RESPONSE_MISSING`, `TEAM_RESPONSE_EMPTY`,
    `TEAM_RESPONSE_FAILED` (after ordinary retries; redacted error type),
    `TEAM_NATURAL_KEY_CONFLICT`, `TEAM_DIVERGENT_SNAPSHOTS`;
  - summary fields `covered_game_ids`, `covered_game_set_hash`,
    `excluded_game_ids`, `excluded_teams` (team → reason).
  `roster_snapshot.jsonl` holds rows for covered games only. A game is
  covered only if both teams have a non-empty, conflict-free, single-hash
  response. An empty response is never coverage.
- Still fail-closed in the writer (no package): malformed response or
  section, an unexpected team, a journal or integrity error, and zero
  covered games. Zero covered games means acquisition did not work; partial
  coverage is never written for blocked or late acquisition, and there is no
  second fetch or retry change.
- New state: `VERIFIED_PARTIAL_CURRENT_SLATE_ROSTER`, from a new
  `verify_partial_roster_observation` beside the full validator, and a small
  dispatcher that picks the validator by `schema_version` and never falls
  back from one to the other. The partial validator checks everything the
  full one does (manifest, marker, season, date, phase, full game set and
  hash, zero conflicts within covered games) plus that the coverage file,
  covered/excluded IDs and hash agree with each other and with the snapshot
  rows. States stay distinct: schedule not imported and package missing →
  `ROSTER_NOT_READY` (retry); empty schedule →
  `VERIFIED_EMPTY_CURRENT_SLATE`; full → `VERIFIED_CURRENT_SLATE_ROSTER`;
  partial → the new state; corrupt, wrong date or game set, or bad hash →
  `CURRENT_SLATE_ROSTER_OBSERVATION_INVALID` (blocking). The newest snapshot
  still wins, as today.
- Consumers:
  - Roster child and daily roster lane: write player/roster rows only for
    teams in covered games; lane status `COMPLETE_PARTIAL_COVERAGE`, with the
    excluded games in the parent receipt. `--reuse-roster-observation` keeps
    requiring a full package.
  - Points/Saves observers (`nhl_prediction_only_common.py`): eligible games
    are intersected with `covered_game_ids`; each other game gets a
    `game_exclusions` row `ROSTER_COVERAGE_EXCLUDED:<reason>`, so
    `coverage_status` is never `FULL_SLATE`. This is an explicit filter, not
    reliance on the database, which may still hold older rows for the bad
    team.
  - SOG observer: drops feature rows for uncovered games before prediction
    and records them in `excluded_players.csv` with the same reason; the
    roster state is kept in `readiness_evidence`.
  - Daily SOG/Points/Saves lanes: restricted to covered games the same way.
  - Mainline cross-market observer and daily moneyline/puck line: no
    per-game exclusion surface exists, so they keep requiring a full package
    and report a distinct blocking reason,
    `CURRENT_SLATE_ROSTER_PARTIAL_COVERAGE_NOT_SUPPORTED`, instead of
    retrying. Extending them needs its own approval (paid odds request plan).
  - Resilient grading (`postgame_reconcile/core.py`): roster checks use the
    dispatcher. A prop/SOG package bound to a partial roster is accepted only
    for rows whose game is in `covered_game_ids`; a row on an uncovered game
    excludes that package as `RESILIENT_ROSTER_GAME_NOT_COVERED`.
    `daily_receipt_source_proofs` rejects partial packages unless the caller
    passes `accept_partial=True` and gets the covered games back, so
    `performance_summary` and HGB keep today's behavior until each is
    extended.
- Compatibility: the full validator, V1 writer output, and every retained V1
  package verify exactly as before; no package is rewritten or relabeled.
  Older code that meets a partial package rejects it (marker is not
  `COMPLETE`), which fails closed.
- Test plan (fixtures, offline): writer — one team missing, empty, failed,
  conflicting, divergent → partial package with the right covered/excluded
  games; all teams bad → no package; malformed/unexpected team → raises;
  complete slate output unchanged against the current writer. Validators —
  full validator rejects a partial package; partial validator rejects
  tampered coverage file, mismatched covered hash, snapshot rows on excluded
  games, wrong date/game set; dispatcher never falls back; all 104 retained
  packages still verify. Consumers — Points/Saves/SOG predict only covered
  games and record exclusions; mainline reports the distinct reason;
  missing package stays `ROSTER_NOT_READY`; reconciliation grades covered
  rows and rejects a package with a row on an uncovered game;
  `daily_receipt_source_proofs` default rejects partial. Contract docs
  (comprehensive capture "Roster observations", prediction-only roster gate,
  `docs/README.md` index) change in the same commit as the code.
- Open choice for the operator: no minimum coverage threshold is proposed;
  any slate with at least one covered game produces a partial package.

### P2.14 Correct the isolated PP-TOI PostgreSQL regression assertion

- Status: **RESOLVED 2026-10-18 — fixture defect, writer correct**. A
  read-only catalog query confirmed production `pp_toi_minutes` is
  `numeric(5,2)` in `nhl.skater_game_logs_raw` and `numeric(6,2)` in
  `nhl.import_skater_logs_stage`. `fill_pp_toi_minutes_from_shift_overlap`
  writes unrounded minutes and the column stores 310 s / 60 as `5.17`, the
  recovered value. The fixture now declares the production scale, and the
  test passes against the configured test DSN (the old fixture reproduces the
  failure). The test reads `NHL_PP_TOI_TEST_DSN` at import, so run alone it
  skips unless `backend/.env` is loaded first; in the full suite it runs.
- Original finding: the previously sandbox-DNS-blocked exact test
  `backend/nhl/tests/test_points_pp_toi_postgres_integration.py::PpToiPostgresWritePathTests::test_daily_postgame_and_backfill_preserve_recovered_source_values`
  was rerun with elevated network access and its configured test DSN. It
  connected successfully, then failed functionally: expected a recovered
  `5.17` value but observed `5.1666666666666667` for 310 seconds / 60.
  The isolated test fixture uses unbounded PostgreSQL `numeric` for the target
  field, so it does not apply a production-style two-decimal scale. The test
  cleanup rolled back the fixture transaction. Do not classify this as DNS or
  production data failure; inspect schema/rounding contract before changing
  either the test or writer.
- The wake event is intended for early host/network responsiveness. No
  separate NHL stir process or LaunchAgent is identified; the retained OS wake
  configuration itself invokes no NHL code or analytical writes. Repository
  sandbox escalation and secret-handling instructions are owned by root
  `AGENTS.md`; the test-specific result above distinguishes that transport
  restriction from the functional precision assertion.

### P2.15 Separate NHL roster acquisition failures from readiness timing

- Status: **CLOSED 2026-11-07 — natural-run acceptance met** over the
  consecutive slates 2026-11-05, 2026-11-06 and 2026-11-07, the last with
  first puck 09:30 PT (game 2026020265, 17:30Z). (1) Every daily run (4, 3
  and 2 runs) recorded a `CERTIFIED_FINAL` prior-day certificate before
  schedule import. (2) The one current-slate roster child (lane `roster`,
  599 rows on 11-07) ran after `import_schedule_today.py`; the second
  `refresh_players_and_roster_today.py` call in `shared_prerequisites`
  covers the prior slate's players (153 rows = 11-06's slate). (3) On 11-07
  the child and parent roster manifest SHA-256 agree (`cf5ed131…`), coverage
  `FULL`, transaction `COMMITTED`. (4) Observers before readiness reported
  the exact gap and never reached feature export: 11-07 had one
  `PRIOR_DAY_RECONCILIATION_CERTIFICATE_REQUIRED:PRIOR_DAY_RECONCILIATION_NOT_YET_CREATED`
  at 05:06Z, then `ROSTER_NOT_READY` / `CURRENT_SLATE_SCHEDULE_NOT_IMPORTED`
  until the 13:30Z morning run (28 polls); 11-06 had 30 certificate-required
  polls with no roster or feature work; no raw `FileNotFoundError`. (5) All
  12 games on 11-07 were eligible pregame (0 started-excluded; feature cutoff
  13:47Z, 3h43m before first puck); 0 started-excluded on 11-05 and 11-06.
  No blocked certificate occurred in a daily run during the window.
  Earlier status: IMPLEMENTED LOCALLY — still pending (checked 2026-10-22): no slate with
  first puck before 10:00 PT has occurred since the fix. Corrected 2026-10-22
  (operator): 2026-10-24's first puck (game 2026020168, 17:00Z) is exactly
  10:00 PT, so it is an early slate but does not meet the condition. From the
  official schedule, the first qualifying slates are 2026-11-07 (09:30 PT),
  2026-11-12 (09:00 PT) and 2026-11-22 (09:30 PT). Defects against condition (4): overnight polls
  before the morning schedule import fail with a raw `FileNotFoundError`
  (`slates/<d>/slate_health.json`, 41 polls on 10-22), and the first poll each
  night reports `PRIOR_DATE_EMPTY_SCHEDULE_CERTIFICATE_INVALID` although the
  prior day was not empty, only not yet reconciled. Both fixed 2026-10-22
  (`ea4e8bc7`): a missing current-slate schedule is now `ROSTER_NOT_READY`
  (`CURRENT_SLATE_SCHEDULE_NOT_IMPORTED`, retry on a later poll), and a prior
  day with games but no package fails with
  `PRIOR_DAY_RECONCILIATION_CERTIFICATE_REQUIRED:PRIOR_DAY_RECONCILIATION_NOT_YET_CREATED`.
  Original finding follows. The
  roster producer and daily sequence are unchanged; the prior-day source
  handoff and observer readiness classifications are corrected below.
- Confirmed incident A, slate 2026-09-30, games
  `2026020006`–`2026020008`: Points and Saves observers each failed at
  14:30:10Z with `POINTS_FEATURE_EXPORT_EMPTY` /
  `SAVES_FEATURE_EXPORT_EMPTY`. The daily run began at 14:30:08Z. Its existing
  `refresh_players_and_roster_today.py` child completed at 14:32:11Z, and the
  parent receipt records exit 0, transaction `COMMITTED`, 239 player rows,
  239 roster rows, and 239 roster-status upserts. The immutable package
  verifies all six scheduled teams, three games, 142 snapshot rows, no
  conflicts/exclusions, and prestart observation; all manifest hashes and the
  completion marker verify. The official roster responses were captured
  successfully, including season-specific endpoint resolution. This
  establishes a timing race between an observer poll and the successful
  existing daily acquisition, not an endpoint, identity, normalization, or
  transaction failure. The exact database row state at 14:30:10Z is unknown.
  Later immutable Points and Saves FINAL_PREGAME captures exist.
- Confirmed incident B, slate 2026-10-17, games
  `2026020121`–`2026020134`: the 14:30:08Z and 18:08:23Z daily attempts failed
  in prior-day learning on
  `IMMUTABLE_POINTS_FINAL_PREGAME_RUN_CARDINALITY:0`; the roster stage was
  `NOT_STARTED`. At four in-window Saves polls (15:47–16:32Z), the
  roster-backed query had zero qualifying `roster_status` rows, identities,
  and goalie-history joins. The first retained official roster observation
  arrived at 18:36:36Z after first puck (17:00Z), with complete 28/28 team
  coverage, 687 player rows, 64 goalie identities, and no conflicts or
  exclusions. Later daily receipts record committed roster writes, but no
  pre-puck roster response or write exists in the retained evidence. Saves
  FINAL_PREGAME was missed; later captures were correctly ineligible. This
  was a prior-day certification block followed by late acquisition, not a
  demonstrated provider or normalization failure. Earlier correction
  `142b2619` attempted to protect this timing window by moving roster work
  ahead of reconciliation; that ordering was correctly reversed by
  `79ef060c` because it violates the governing integrity contract.
- Confirmed incident C, slate 2026-10-18, games `2026020135` and
  `2026020136`: the 14:30:07Z parent failed the governed prior-day
  authority/roster child with
  `IMMUTABLE_SAVES_FINAL_PREGAME_RUN_CARDINALITY:0`. The child summary reports
  zero external requests, database requests, and database writes; schedule
  import was its only completed child stage. No current-slate roster package
  or transaction was attempted. Points/Saves observer polls first reported
  empty feature exports before their later polls began failing the prior-day
  reconciliation certificate gate. The empty exports therefore do not prove
  an October 18 official roster response failure. Immutable same-day
  FINAL_PREGAME predictions were not produced in the retained evidence.
- Also on October 18, the 14:54:54Z mainline observer invoked
  `run_nhl_postgame_reconciliation --authority-roster-acquisition 2026-10-17`
  and received exit 5 before schedule export or phase selection. The parent
  retained only `CalledProcessError` and the exit code; the precise
  `IMMUTABLE_CROSS_MARKET_FINAL_PREGAME_RUN_CARDINALITY:0` predicate is
  reconstructed from the invocation and retained source state, not captured
  child output. This is a separate prior-day source-handoff failure, not an
  October 18 roster acquisition attempt. It shares the broader prerequisite
  theme but is distinct from the daily run's missing-Saves-card predicate.
- Common cause determination: `*_FEATURE_EXPORT_EMPTY` was a symptom, not a
  unique root cause. September 30 verifies an observer poll before successful
  acquisition; October 17 verifies prior-day learning prevented timely
  acquisition; October 18 verifies certification stopped acquisition
  altogether. Current evidence does not prove every empty export from
  September 22–October 18 had one of these exact mechanisms. Later successful
  packages do not establish what was available at earlier polls. No confirmed
  incident demonstrates an official endpoint outage, schedule/game mismatch,
  player normalization conflict, or roster transaction failure.
- Source contract: `/v1/roster/{team}/current` (or its recorded season path)
  gives an observed team-roster membership snapshot. It does not guarantee
  who is dressed, an active lineup, or the starting goalie. Those require
  their own provenance and qualification. The acquisition child journals
  source responses, writes immutable package evidence before roster DML,
  normalizes the batch before mutation, and commits player/roster rows
  transactionally; ordinary retries remain configured. Full scheduled-team
  and game coverage plus package integrity remain required.
- Permanent repair proposal: retain the one existing acquisition after
  prior-day certification and canonical schedule validation; keep Points,
  Saves, and mainline observers gated on the date-bound certificate and a
  complete valid same-slate roster package before feature export. An observer
  that starts earlier must expose the unmet prerequisite, not present an empty
  feature query as a provider diagnosis. If certification fails, investigate
  and repair the actual prior-day evidence or contract; never move roster
  acquisition ahead of certification. If later receipts show certification
  succeeded but roster completion lagged observers, correct sequencing within
  the existing daily graph without a second provider acquisition or retry
  policy change.
- Implemented locally: mainline authority acquisition, local source
  preflight, database identity preflight, and reconciliation execution now all
  use the reconciler's `--prior-learning` semantics. Missing Saves and
  cross-market cards are explicitly ungradeable in that mode; direct mode,
  duplicate-card, and present-card integrity requirements remain strict. The
  mainline checks the completed reconciliation certificate against the
  expected prior-date game IDs before proceeding. A database query returning
  no prior games is accepted only with a verified empty official schedule.
  Child stage, exit code, and bounded redacted stdout/stderr are retained in
  the parent observer receipt on failure.
- Implemented locally: a missing current-slate roster package now produces
  `ROSTER_NOT_READY` in Points/Saves and mainline observer receipts, with
  `retry_eligible_on_later_poll=true`; feature export and prediction
  publication are not attempted. Present invalid roster packages remain
  blocking failures. Later ordinary 900-second polls recheck prerequisites;
  no manual retry or scheduling change was added. Readiness still requires
  the date/game-set-bound, complete, hash-valid, strictly prestart package.
- Verification: 117 focused offline tests passed with 15 subtests across
  prior-learning modes, absent/duplicate/corrupt prediction cards, official
  certificate and game-set validation, child diagnostic redaction, the
  September 30 style roster timing race and later-poll retry, observer gates,
  game-level prediction publication, and daily startup ordering. No
  production command, provider request, paid odds call, or database write was
  run for this correction.
- Natural-run acceptance: over at least three consecutive ordinary NHL
  slates, including one with first puck before 10:00 PT, confirm (1) a valid
  prior-day certificate precedes schedule and roster work, (2) exactly one
  governed current-slate roster child runs after schedule validation, (3) its
  source response package, manifest, DB commit/rollback, and parent receipt
  agree, (4) observers before readiness report the exact missing
  certificate/package and do not reach feature export, and (5) once the
  package is complete and prestart, qualified game-level predictions can be
  retained. Also verify a blocked certificate prevents roster and
  history-dependent work. Partial roster coverage is P2.13's (implemented
  2026-10-22); it does not change this timing contract.
- Remaining evidence: no retained official request journal for the October
  17 pre-acquisition window; no database snapshot at the exact September 30
  observer timestamp; and no full stage-by-stage source/transaction evidence
  for every historical empty-export date. Classify those cases from natural
  run receipts rather than inferring from final feature counts.

- First post-correction natural observer evidence, 2026-10-18:
  - Installed `com.proppadia.nhl.mainline-cross-market-shadow` and
    `com.proppadia.nhl.morning-orchestration` both point to this checkout's
    `.venv/bin/python`, scripts, and working directory. The mainline LaunchAgent
    runs every 900 seconds. The morning agent runs at 07:30 local time. No
    post-`e4cdee47` morning/daily receipt existed at 18:27Z; the retained daily
    attempts at 14:07Z and 14:30Z predate the commit and stopped on missing
    immutable capture cardinality. Current-slate schedule-after-certificate
    and current roster acquisition ordering therefore remain unverified.
  - At 18:10:42Z, Points, Saves, and SOG child observers ran before the parent
    completed its handoff and each retained
    `PRIOR_DAY_RECONCILIATION_CERTIFICATE_REQUIRED:PRIOR_DATE_EMPTY_SCHEDULE_CERTIFICATE_INVALID`.
    The parent then used prior-learning acquisition for October 17, retained
    14 official game outcomes for IDs `2026020121`–`2026020134`, imported the
    schedule with a recorded transaction commit (14 rows considered, 11
    updated, 3 unchanged), and wrote reconciliation package
    `reconciliation=2d607370c4cf8766886f`. The implemented certificate
    validator passed exact date/game coverage, completion marker, and hashes
    as `CERTIFIED_FINAL`. The parent stopped before current-slate feature
    export because the October 18 roster package was missing. It recorded
    `ROSTER_NOT_READY`, `retry_eligible_on_later_poll=true`,
    `feature_export_started=false`, and zero odds calls/credits.
  - At 18:27:11Z, the parent revalidated that certificate and linked all three
    child status files. Points and Saves reported
    `ROSTER_NOT_READY`, `feature_export_started=false`,
    `prediction_attempt_created=false`, and
    `retry_eligible_on_later_poll=true`. SOG also stopped before publication,
    but recorded `FAILED_WARN_ONLY` with
    `RosterObservationNotReady:CURRENT_SLATE_ROSTER_OBSERVATION_MISSING` and
    omitted the retry flag. Its 900-second parent polling still invokes it
    again, but the lane receipt misclassifies a retryable readiness condition.
    This is a confirmed SOG status-classification gap; see P2.16.
  - The retained October 18 canonical schedule contains games `2026020135`
    (22:00Z) and `2026020136` (00:00Z next day). Both were still prestart at
    the second poll. No October 18 roster observation or post-correction
    Points/Saves/SOG prediction card existed at that time. An earlier SOG
    MIDDAY card at 16:10Z predates both `79ef060c` and `e4cdee47`; its receipt
    has no prior-day certificate evidence and does not verify a governed
    reconciliation-first capture. The mainline LaunchAgent does not acquire
    the current-slate roster;
    without the existing daily roster stage, the two remaining eligible games
    are at risk of being missed. No missing prediction is represented as a
    successful capture.
- Natural-run classification at 18:27Z: prior-day official outcomes and
  certification **PASS**; October 18 canonical schedule artifact **PASS** as
  retained evidence, but its post-certificate daily validation **NOT YET
  VERIFIED**; current-slate roster **BLOCKED / NOT ACQUIRED**; Points and Saves
  **EXPECTED READINESS SKIP** with retry; SOG **BLOCKED** with an incorrect
  status label; post-correction immutable prediction capture **NOT YET
  VERIFIED**; mainline **EXPECTED READINESS SKIP** before feature export and
  odds. No post-correction paid odds calls occurred.
- Successful natural run `nhldaily_20261018T183659295070Z_49d62ee8`, 18:36:59–
  18:40:32Z, supersedes the earlier “daily sequencing not verified” finding:
  - Its nested prior-learning evidence reuses the October 17
    `CERTIFIED_FINAL` package for all 14 canonical games. The package completion
    marker is 18:12:09Z, before this run began. `_cmd_daily_impl` verifies the
    date-bound certificate before calling schedule import; the retained child
    order then places schedule import before the current-slate roster child.
  - The single governed October 18 roster observation covers both games and all
    four scheduled teams, contains 100 rows from four official API responses,
    has no missing teams, conflicts, duplicate rows, exclusions, or divergent
    snapshots, and is strictly prestart at 18:37:02Z. Its manifest and
    completion marker verify; the 100 player/roster/status upserts are recorded
    `COMMITTED`.
  - The separate 686-row `refresh_players_and_roster_today.py` child is not a
    second current-slate capture. The daily caller passes `SLATE_DATE=yday`
    during prior-date history finalization; for this run that target is October
    17. Its 686 roster-status upserts are also recorded `COMMITTED`, and it
    emits no current-slate observation manifest. The distinct
    `refresh_all_team_rosters.py` child is the full-league player/identity
    refresh. No evidence supports removing either historical/full-league step.
  - Both games (`2026020135`, `2026020136`) were eligible. The feature cutoff
    was 18:40:03Z, before the first 22:00Z start. SOG retained 91 scored rows
    (0 unscored), Points 300 rows from 100 scoring inputs, and Saves 9 rows.
    Prediction and source-feature hashes in the parent match retained files;
    model identity validation passed for each lane. These are daily run-bound
    predictions, not independent immutable FINAL_PREGAME observer cards.
  - The daily odds observation completed with 42/42 authorized credits across
    three network attempts. Moneyline V3 production and V2 shadow outputs are
    explicitly `run_type=REFRESH`, bound to that odds manifest; this is not
    labeled or counted as FINAL_PREGAME. At 18:42:15Z the mainline LaunchAgent
    retained a separate `MIDDAY` capture and consumed 6 credits. Points/Saves
    reported `NOOP_OUTSIDE_PREDICTION_WINDOW`, and SOG `NOOP_OUTSIDE_WINDOW`;
    no lane FINAL_PREGAME card was retained by that poll.
  - The daily run, roster, and odds manifests each pass checksum verification.
    The remaining natural-run acceptance is a poll inside the 20–75 minute
    first-start window: verify qualified prestart game cards and immutable
    manifests, including SOG’s missing-roster classification after a valid
    roster has arrived. The 18:42 no-op does not exercise P2.16.

### P2.16 Classify SOG roster-not-ready observer results

- Status: **RESOLVED 2026-10-18 (`32c46e59`) — natural-poll acceptance
  pending**. The SOG observer now reports `RosterObservationNotReady` as
  `ROSTER_NOT_READY` with `retry_eligible_on_later_poll`, no feature export,
  and no prediction attempt, as Points/Saves do. Certificate and
  roster-integrity gates are unchanged. Covered by
  `test_missing_current_roster_package_is_retryable_not_a_failure`.
- Evidence: the 2026-10-18 18:27:11Z SOG child receipt contains a valid
  October 17 `CERTIFIED_FINAL` certificate, then fails on
  `RosterObservationNotReady:CURRENT_SLATE_ROSTER_OBSERVATION_MISSING`. It
  reports `FAILED_WARN_ONLY` and lacks `retry_eligible_on_later_poll`; no
  prediction attempt, market request, or paid credit is recorded. The parent
  receipt links the SOG status file. Points and Saves classify this same
  missing-package condition as `ROSTER_NOT_READY` and retry eligible.
- Recommended correction: make the SOG observer serialize the existing
  `RosterObservationNotReady` exception as `ROSTER_NOT_READY`, with the same
  retry and no-attempt fields used by Points/Saves. Preserve all certificate,
  roster-integrity, chronology, and qualification gates. No code or scheduler
  change is authorized by this verification entry.
- Acceptance: on a natural poll with a valid prior-day certificate and absent
  current-slate roster package, SOG reports `ROSTER_NOT_READY`, creates no
  prediction attempt, and is invoked again by the ordinary mainline interval;
  after a valid date-bound package arrives, it proceeds only for individually
  qualified prestart games.

### P2.17 Resolve final-pregame evidence per game without rewriting captures

- Status: **IMPLEMENTED — reconciliation source discovery, selection, and separate grading outputs added; bounded retained-slate acceptance found and corrected source-discovery defects; natural-run acceptance remains open**. Partially verified 2026-10-22: natural reconciliations on 10-19, 10-20 and 10-21 select per game and are proof-valid in every lane (10-20: Points 546 of 1,092 candidates, SOG 8,472 of 42,360), and cross-market selection drew from two sources on the staggered 10-20 slate. Not yet exercised: the prop MIDDAY fallback when FINAL_PREGAME is missing. Exercised naturally 2026-10-24: the 10-23 SOG observer missed FINAL_PREGAME during the 2026-10-23 environment outage (only MIDDAY was captured); after `15bbbc5e` fixed the summary crash on the empty legacy SOG grade, reconciliation `7f90c298d21e1842b342` graded resilient SOG from MIDDAY with every lane FULL (941-292, 267 did-not-play). Known limit: for Moneyline games 141–145 the later 21:50Z FINAL_PREGAME was excluded as `RESILIENT_CROSS_MARKET_FEATURE_CUTOFF_UNPROVEN`, so they graded from the 19:00Z REFRESH.
- Implementation lineage reviewed here: `e4cdee47` establishes the prior-learning
  handoff and observer readiness gates; `e6a9f976` integrates the distinct
  `RESILIENT_PREGAME` reconciliation population; `41b66d64` tightens durable
  receipt binding; `0dabaad3` adds research-only evidence classes and grading;
  `087da78d` records the October 18 `NOT_READY` outcome follow-up. These
  commits do not change Moneyline model authority or legacy FINAL_PREGAME
  populations.
- Evidence: mainline, SOG, Points, and Saves AUTO phase selection is keyed to
  the earliest unstarted game and its 20–75 minute window. Their publication
  eligibility and final durability checks are per game. However, each lane's
  immutable publication identity is slate/phase scoped: SOG will not publish
  again when the phase run exists; Points/Saves return the same canonical run
  idempotently and reject competing runs; ordinary mainline polls suppress a
  repeated phase. Direct reconciliation requires exactly one cross-market
  FINAL_PREGAME state and one SOG FINAL_PREGAME run. Points absence is
  ungradeable; Saves absence is allowed only in prior-learning mode.
- Consequence: if a first immutable phase package excludes a later game because
  that game's inputs are not yet qualified, subsequent polls cannot add its
  otherwise valid pregame predictions. A missed first window can still yield
  a later partial package for unstarted games if no phase card exists. Started
  games remain excluded. REFRESH/MIDDAY cross-market evidence is not currently
  accepted as the direct FINAL_PREGAME source. The Oct. 18 18:42Z poll was
  outside AUTO's window; it retained MIDDAY mainline evidence and no prop
  FINAL_PREGAME cards, so it does not itself demonstrate a missed eligible
  prediction window.
- Authorized policy: add a separately identified RESILIENT_PREGAME population
  while preserving historical FINAL_PREGAME grades and exact-one source
  semantics unchanged. Moneyline/Puck Line may use MIDDAY, FINAL_PREGAME, and
  REFRESH; SOG/Points/Saves may use MIDDAY and FINAL_PREGAME. Model roles,
  SOG arms/contracts, Points player-game ladders, and Saves goalie-game
  distributions remain isolated and atomic. Select latest eligible durable
  publication; exact-time identical payloads break ties by lexical source
  path, while conflicting ties fail. Prediction scoring is separate from
  quote matching/returns. No retrospective grade rewrite is allowed.
- Implemented: reconciliation discovers sources through retained daily parent
  receipts and mainline observer receipts linked to Points/Saves/SOG child
  receipts. It verifies source manifests and row hashes, exact preceding
  `CERTIFIED_FINAL` certificate, complete date-bound roster evidence, phase,
  model/contract identity, and prestart feature/publication times. Moneyline
  production V3 and shadow V2 remain separate, as do Puck Line and SOG arms.
  Points ladders (0.5/1.5/2.5) and Saves distributions (18.5–30.5) are selected
  as complete single-source groups. Invalid present groups are excluded with
  explicit reasons; corrupt linked packages and conflicting ties fail closed.
- Reconciliation now emits `resilient_finalization_index.json`, separate
  `graded_resilient_*.csv` files, missing-prediction surfaces, and summary
  denominators. Official outcome certification remains prior to grading.
  Legacy FINAL_PREGAME resolver defaults and `graded_*.csv` grading logic are
  preserved; the reconciliation command has a separate resilient mode that
  permits a missing final card to be classified ungradeable while selecting
  only independently verified resilient evidence. Duplicate/corrupt present
  final cards remain blocking. No original source capture or historical grade
  is rewritten.
- Historical source artifacts without verifiable certificate/roster receipt
  linkage remain unqualified. No missing proof is inferred. Quote attachment
  and return evaluation remain separate from prediction-quality scoring.
- Bounded read-only acceptance on the certified 2026-10-14 slate (two games,
  starts 23:30Z and 00:30Z) qualifies Moneyline V3 production 2/2 and V2
  shadow 2/2 from REFRESH, plus Puck Line 2/2 from REFRESH. The latest valid
  cross-market capture was REFRESH. The current proof-complete replay selects
  zero SOG, Points, and Saves groups. An earlier replay counted 1,482 SOG
  groups from MIDDAY; that result is superseded because the source was not
  linked to a contemporaneous certified parent and the adapter used the later
  daily reference stage end as durability evidence. No resilient grade files
  were published by that read-only replay. Repeated receipt references do not
  represent distinct source captures. The status-directory inventory found
  MIDDAY and FINAL_PREGAME prop packages, but the captured child receipts lack
  source-time certificate/roster linkage; their prediction rows remain
  ungradeable in this population.
  The legacy FINAL_PREGAME population graded 2 Moneyline, 2 Puck Line, 1,491
  SOG, 285 Points, and 117 Saves rows. Resilient coverage added no game-level
  coverage beyond those legacy rows; it produced a separate V2 shadow
  denominator and independently selected the later qualifying REFRESH
  evidence. Points and Saves had MIDDAY and FINAL_PREGAME immutable
  packages plus captured observer status receipts, but those receipts do not
  bind the packages to the exact parent receipt, prior certificate, and roster
  manifest. They therefore remain unqualified in RESILIENT_PREGAME despite
  existing legacy FINAL grades. The SOG packages likewise lack proof-complete
  capture-parent linkage and durable publication evidence; none qualifies.
- The only retained recent slate found with an earlier market REFRESH and no
  FINAL_PREGAME cross-market package was 2026-10-17. Its REFRESH source was
  published at 23:29:04Z, after first puck at 17:00Z. Retained roster reuse
  validation also reports `strictly_prestart` failure. It is correctly
  ineligible and yielded zero selected groups; it is not a valid example of
  recoverable pregame fallback coverage.
- Source-proof review distinguishes missing predictions from missing retained
  lineage and invalid chronology. On 2026-10-14 the two standalone mainline
  observer sources without a feature cutoff are excluded as
  `RESILIENT_CROSS_MARKET_FEATURE_CUTOFF_UNPROVEN`. Points/Saves/SOG packages
  with standalone captured status files but no parent-bound certificate and
  roster evidence are reported as
  `RESILIENT_PROP_PARENT_CERTIFICATE_ROSTER_LINKAGE_MISSING`. These are
  prospective receipt-linkage acceptance gaps, not grounds to infer historic
  proof from neighboring receipts.
- The bounded replay found and corrected integration defects: older daily
  receipts may express certification as an exact `REUSED_VALID_PACKAGE` path
  plus `FINAL` status; the verifier now validates that package directly. The
  resolver accepts legacy SOG cutoff aliases and metadata-bound run identity.
  A later daily receipt cannot supply missing capture-time SOG certificate,
  roster, or durability proof.
  It also discovers a Puck Line sibling file when the parent links another
  prediction file in the same manifest-bound package, handles empty Moneyline
  populations, and preserves valid multi-row SOG player/line identities.
- Legacy artifact comparison on 2026-10-14 retained row counts unchanged and
  confirmed Moneyline, Puck Line, Points, and Saves recomputed shared grade
  values exactly. SOG matched apart from three `p_sog_7_plus` values differing
  by at most 3.31e-24 from CSV floating-point round-trip; the grading timestamp
  matched when the retained timestamp was used. Existing legacy grade files
  were hash-identical before and after the read-only resilient evaluation;
  source package manifests verified, and no artifacts were rewritten.
- Current discoverability limit: Moneyline/Puck Line outputs linked by daily
  parent receipts can qualify when their full feature cutoff is bound. A
  standalone mainline observer capture with no distinct feature-cutoff proof
  is explicitly excluded as `RESILIENT_CROSS_MARKET_FEATURE_CUTOFF_UNPROVEN`;
  prediction timestamps are not substituted. Prop packages require an exact
  capture-parent/child link with matching certified history and roster proof,
  plus a post-publication child receipt timestamp or hash-bound completion
  timestamp. Points/Saves observer receipts now record
  `durable_publication_timestamp_utc` after atomic package publication; SOG
  observer receipts record it after the completion marker and final manifest.
  A daily SOG reference must link the exact captured observer receipt and
  cannot borrow the daily lane's later end time.
- Verification: focused selector and adapter tests cover receipt-bound lane
  grading for Moneyline production/shadow, Puck Line, SOG, Points, and Saves,
  coherent Points/Saves groups, source lineage, empty coverage, chronology, and
  legacy certificate/observer gates.
  The acceptance correction's focused run passed 22 tests and 4 subtests.
  The prior broad offline NHL suite, before this receipt-timestamp correction,
  passed 466 tests and 26 subtests when excluding the unrelated historical
  identity fixture and the PostgreSQL integration test.
- Acceptance verification: the integrated adapter was run read-only against
  retained final outcomes for 2026-10-14 and 2026-10-17. The corrected 10/14
  replay selects Moneyline V3 and V2 separately for game IDs `2026020106` and
  `2026020107`, and Puck Line for both; prop selection and grades are empty.
  The 10/17 replay selects nothing because no source has complete prestart
  proof. The
  broad offline NHL suite passed 466 tests and 26 subtests when excluding the
  unrelated stale retained-receipt-count assertion and the PostgreSQL
  integration test. The historical identity test still expects 45 receipts
  and 28 runs per lane, but the retained range now contains 47 receipts and
  30 SOG, 30 Points, and 30 Saves runs; recomputation found zero package or
  prediction-hash failures. This stale fixture assertion is unrelated to
  resilient grading, so it was not changed. The
  PostgreSQL test requires creating and populating a schema through a
  non-loopback DSN configured in `backend/.env`; it was not run because an
  isolated database was not available and production database writes are
  prohibited.
- Forward evidence check: the 2026-10-18 SOG MIDDAY package has 1,593
  predictions for games `2026020135` and `2026020136`, and its source manifest
  hash matches the later daily receipt. Its capture-time child status says
  `NONE_PREDICTION_ONLY`, contains no prior certificate or roster evidence, and
  the package has no `RUN_COMPLETE.json`. The source-time mainline receipt is
  `FAILED_WARN_ONLY` with no certificate. The later 18:36 daily certificate
  and roster reference cannot qualify this earlier source. The Points/Saves
  observers reported readiness failures until 18:27Z, then
  `NOOP_OUTSIDE_PREDICTION_WINDOW`; no observer packages were captured. Polls
  through 19:42Z contain no new captured prop source after commit `46f879a3`.
  The preferred final window for the first game begins at 20:45Z, beyond the
  latest retained poll. These retained polls predate `f593daec`; no natural
  captured source exists after that acceptance baseline in the inspected
  artifacts, so the receipt changes have not yet received live natural-run
  acceptance.
- Research evidence classification and grading: **IMPLEMENTED; bounded offline
  evaluation complete; prospective natural-run acceptance remains open.** The
  separate research-only population uses `VERIFIED_PROSPECTIVE`,
  `CORROBORATED_PREGAME`, and `CHRONOLOGY_UNVERIFIED`; it does not relax
  governed `RESILIENT_PREGAME`, alter legacy grades, or feed promotion or
  betting-edge claims. The read-only evaluator is
  `backend/nhl/scripts/evaluate_nhl_prediction_evidence_research.py`; code and
  focused tests are in `backend/nhl/research/prediction_evidence.py` and
  `backend/nhl/tests/test_nhl_prediction_evidence_research.py`.
- Bounded outputs: `artifacts/analysis/nhl/prediction_evidence_research/`
  `evaluation=a418d176b1fac502` (ignored generated evidence; do not stage).
  Certified outcomes were verified for 10/14 (2 games) and 10/17 (14 games).
  October 14 selected 497 SOG atomic model/player groups (1,491 rows), 95
  Points player-game ladders (285 rows), and 9 Saves goalie-game distributions
  (117 rows). October 17 selected 3,754 SOG groups (11,262 rows). Every
  selected group classified `CORROBORATED_PREGAME`; none was
  `VERIFIED_PROSPECTIVE`. October 18 selected 531 SOG groups (1,593 rows) for
  two games, but did not grade them because no complete certified-final
  outcomes existed in the retained set. No Points/Saves package was found on
  October 17 or 18. Candidate phases overlap and are not additive.
- Graded denominators: 10/14 had 1,233 participating SOG rows (258 unique
  game-player-line identities), 210 participating Points rows (70 players x
  3 lines), and 52 started-goalie Saves rows (4 goalies x 13 lines). October
  17 SOG had 8,727 participating rows (2,127 unique game-player-line
  identities). Nonparticipants and nonstarters remain in output artifacts but
  are excluded by the lane graders from scored metrics. These selections add
  497 SOG, 95 Points, and 9 Saves atomic groups beyond prior governed resilient
  selections on 10/14 and 3,754 SOG groups on 10/17; they add zero prediction
  identities beyond the existing legacy FINAL_PREGAME grade sets. October 18
  is not yet gradeable.
- Replay reproduced all retained SOG, Points, and Saves packages in scope
  with matching identities and maximum probability/value differences below
  `1e-12` (maximum observed approximately `3.6e-15`). Replay does not prove
  historical input availability at the asserted cutoff. Receipt chronology
  and retained snapshots support `CORROBORATED_PREGAME`, but historical source
  hashes are not bound at publication and source-time certificate/roster proof
  is incomplete. Legacy grade hashes for 10/14 and 10/17 were identical
  before/after. Research artifacts contain the grade rows, source references,
  denominators, exclusions, and per-role/line Brier and log-loss metrics;
  quote/return eligibility is separate. Summary `input_set_sha256` is
  `de3613525452e4fa1ee2ec9fbaf69a4807091f58de8ada521b6443c23b26ab97`.
- Observed Brier/log-loss ranges across the artifact's model-role/line slices:
  10/14 SOG `0.0605–0.2448` / `0.2142–0.8504`; Points
  `0.3324–0.4057` / `0.9611–1.1373`; Saves `0.0136–0.3262` /
  `0.1174–0.8901`. October 17 SOG: `0.0796–0.2364` /
  `0.2802–0.7218`. These small retained slates and selected participation
  populations support descriptive research metrics only.
- Reproduce with `./bin/python -m
  backend.nhl.scripts.evaluate_nhl_prediction_evidence_research`; the evaluator
  hashes source inputs and code into a new append-only local evaluation
  directory. The generated CSVs remain ignored and are not committed.
- Verification: 7 focused evidence-classification tests and 12 existing
  resilient-selection/grading tests passed (19 total); `git diff --check`
  passed. This is offline implementation and retained-artifact acceptance,
  not natural-run acceptance. Retrospective file replacement and actual
  availability of every historical feature input at its asserted cutoff
  remain unresolved; no timestamp, outcome, certificate, or roster proof was
  reconstructed.
- October 18 outcome follow-up: **NOT_READY**. No retained
  `artifacts/operational/nhl/postgame_reconciliation/2026-10-18/` package or
  certified-final artifact exists for its two canonical games. Retained
  `cross_market_shadow` `canonical_outcomes.csv` files are not an official
  final-outcome reconciliation certificate and were not substituted. The
  existing research evaluator was not run for another grading pass. The
  531-group, 1,593-row SOG MIDDAY source still classifies
  `CORROBORATED_PREGAME`; its prediction-file SHA-256 still matches the
  retained evidence index. The six previously checked Oct 14/17 legacy grade
  hashes also still match. Grading must wait for the ordinary process to
  produce a complete, date-bound certified-final package; do not reconstruct
  or infer outcomes. Follow-up verification was read-only; no test was needed.
- Remaining acceptance: tests for phase combinations, missed windows,
  staggered starts, later
  game capture after earlier start, no rewriting or duplicate final evidence,
  deterministic selection and conflicts, exact-one reconciliation, partial
  coverage/ungradeable identities, corrupt/wrong-date/hash evidence, certified
  history and roster gates, strict prestart durability, coherent ladder and
  distribution groups, model-role isolation, separate grading denominators,
  legacy output equivalence, and delayed/absent quote attachment. Natural-run
  acceptance must retain distinct legacy and resilient populations with
  source lineage and honest partial/empty classifications. The 20–75 minute
  AUTO window remains a scheduling preference; per-game chronology and source
  integrity remain hard requirements.

### P2.3 Close documented historical source-integrity gaps

- Status: **RESOLVED 2026-10-18 (`56aef033`)**. The research-only
  `backend/nhl/sql/export_points_history_challenger.sql` now keeps unknown
  attempts NULL per row, as the production export does since `99284ff0`;
  `backend/nhl/tests/test_points_attempt_missingness_sql.py` holds both
  exporters to that rule. Challenger outputs made before this date keep the
  old zero conflation. Previously it coalesced NULL shot attempts to zero. The 2026 recovery report separately records 648
  unreconciled observations that remain NULL; these are unresolved evidence,
  not confirmed incorrect values.
- References: `docs/nhl/points_shot_attempts_2026_source_recovery.md`;
  `docs/nhl/points_shot_attempts_2025_recovery_execution_2026-10-16.md`;
  `backend/nhl/research/NHL_2023_2024_SHOT_ATTEMPTS_RECOVERY_EXECUTION_2026-10-16.md`;
  `docs/nhl/pp_toi_historical_recovery_execution_2026-10-16.md`.
- Completion: ensure the research exporter preserves unknown-versus-zero
  semantics and has a focused regression check. Keep unresolved observations
  NULL unless new official evidence validates them individually.

### P2.4 Validate bounded preseason total-TOI NULL population

- Status: **CLOSED 2026-10-22 — faithful to source; no correction**. All
  140 NULL `toi_minutes` rows in `nhl.skater_game_logs_raw` belong to skaters
  who appear in the official FINAL boxscores. All four games are
  `limitedScoring=true`, with no skater `toi`, `shifts: 0` and no shift-chart
  shift records (goal events only); goalies have TOI. Shots on goal and blocks
  match the boxscores on all 140 rows. These are the only preseason games
  since 2026-09-15 with NULL TOI. The before/after proposal is all
  `OFFICIAL_UNAVAILABLE`, so nothing is repaired; keep the rows NULL and never
  impute zero. Read-only evidence (research login, git-ignored):
  `artifacts/analysis/nhl/p2_4_preseason_toi_validation/` (raw responses,
  comparison, proposal; sha256 of `SHA256SUMS`
  `32dffe90d70a9f47c511eed7e0a1bd409dde9dc270b0388363b7de7a7ff406b4`). Side
  check: `goals`, `assists`, `points` and `hits` are NULL on nearly every row
  of that table since 2026-09-15. That is by design: the daily stage-to-raw
  promotion does not carry those columns, no production reader uses them, and
  Points outcomes come from the reconciliation packages. Original finding
  follows. A
  bounded read-only 30-day diagnostic found 140 NULL `toi_minutes` across
  four completed game-type-1 games: `2026010002` (2026-09-19, 32 rows),
  `2026010020` and `2026010022` (2026-09-21, 36 rows each), and
  `2026010044` (2026-09-24, 36 rows). The same 30-day window had one zero
  total-TOI row and 3,419 NULL `pp_toi_minutes` values. These are reported
  diagnostics, not the cause of the October 17 exit code; the script applies
  no failure threshold to these window counts. Do not infer zero TOI or repair
  the 140 rows without official source evidence and a separately authorized
  correction.
- Completion: validate the exact player-game rows against official final-game
  boxscores and source coverage, retain a hashed before/after proposal, and
  obtain separate authorization before any production correction.

### P2.5 Complete the October 17 prospective performance synthesis

- Status: **ANALYSIS COMPLETE — descriptive only**. The retained 2026 daily
  grade summaries through October 16 were deduplicated by latest slate-date
  revision and synthesized with the existing paired Moneyline, Puck Line,
  SOG, and Points analyses. The result preserves separate model roles and
  evaluation windows, reports settled denominators, and does not alter
  production authority. Moneyline and Puck Line have bounded single-book
  descriptive ROI studies; SOG has partial market coverage; Points and Saves
  do not have complete bound market coverage. No ROI is inferred for the
  latter lanes.
- References: `docs/nhl/2026_prospective_performance_evaluation_2026-10-17.md`;
  `artifacts/analysis/nhl/moneyline_prospective_performance/2026-10-13/`;
  `artifacts/analysis/nhl/puck_line_framework_viability/2026-10-14/`;
  `artifacts/analysis/nhl/sog_fixed_blend_prospective_evaluation/2026-10-14/`;
  latest per-date learning summaries under
  `artifacts/operational/nhl/postgame_reconciliation/learning_restatements/`.
- Completion: no further action for this synthesis. Continue the three
  bounded follow-ups listed in its report without changing current production
  models.

### P2.6 Define and implement an all-candidate raw CSV research export

- Status: **COMPLETE — full available regular-season window exported through
  October 17, 2026**. The offline exporter and focused tests are in
  `backend/nhl/scripts/export_nhl_all_candidate_evaluation.py` and
  `backend/nhl/tests/test_all_candidate_evaluation_export.py`. The full-window
  README and lightweight manifest are at
  `artifacts/analysis/nhl/all_candidate_evaluation_export/full_window_2026-10-17/`.
  Its three full-window CSV outputs are generated local artifacts and are
  intentionally not tracked in Git. A fresh checkout does not contain them;
  regenerate from retained local evidence with the documented exporter and use
  the manifest's relative filenames and SHA-256 values to verify local outputs.
  It covers **September 29 through October 17**. Game-type-1 preseason rows
  from September 19–26 and rows without proven regular-season identity are
  excluded and counted in the manifest. The October 16 bounded sample remains
  unchanged as an engineering fixture.
- Full-window package contains 111,676 unique candidate predictions and
  207,582 chronology-qualified candidate/book quotes. Outcomes are settled on
  88,429 candidates and unresolved on 23,247. EV and edge are available on
  205,446 quote rows. Per-date, per-game, market/model-arm, quote, outcome,
  exclusion, and conditional prediction counts are retained in the manifest.
  October 17 includes 3,054 conditional predictions across four games, sourced
  from the latest retained parent run's eligible game IDs; all remain
  unresolved. September 29 is the first date with canonical game type 2.
- The quote export joins Odds API normalized observations by canonical event,
  player identity, market, line, and side. It binds source market-update and
  observation times before prediction time and scheduled start, keeps the
  latest eligible quote per candidate and sportsbook, and retains candidates
  without eligible quotes in `candidate_quote_coverage.csv`. Moneyline includes
  the audited ledger when available. Puck Line has no retained qualified
  quotes. EV/edge remain unavailable where price or valid market probability is
  absent. Normalized player-market edge uses raw implied probability including
  bookmaker margin. Unmatched candidate/quote coverage and unresolved outcomes
  must not be interpreted as zero prices or settled results.
- Evidence limitation: the full-window candidate population is the latest
  retained reconciliation package per slate, augmented with retained SOG and
  Puck Line arms and the October 17 parent-run predictions. It is not a
  complete inventory of every superseded daily capture. Started-game rows and
  rows without strict chronology are excluded; the manifest records these
  exclusions. The October 17 late run has only four eligible pregame games,
  while October 16 is a two-game slate. Neither is a representative performance
  sample. The SOG cold-start shadow arms have much larger candidate populations
  than the production arm and must be analyzed separately.
- Reference: `docs/nhl/2026_prospective_performance_evaluation_2026-10-17.md`
  (Practical raw CSV export contract); `docs/NHL SOG Command Deck.md`; sample
  export manifest and README in the artifact directory.
- Completion: preserve the raw package and write any filtering as a separate
  derived CSV with filter expression/version/hash and the parent raw-package
  manifest hash. Do not change existing manual-upload behavior or imply that a
  candidate was executed.

### P2.7 Evaluate 2026 Moneyline favorites, pricing, and V3/V2 disagreement

- Status: **ANALYSIS COMPLETE — descriptive, 120 settled paired games**. The
  full September 29–October 17 population contains 124 games, 120 settled and
  four unresolved. BetOnline has strict chronology-qualified two-sided prices
  on all 120 settled games. V3 probability performance is slightly better by
  accuracy and Brier than the no-vig BetOnline market; V3/V2 and favorite/dog
  ROI results remain exploratory. The original 89-game study overlaps exactly
  with 89 of the full settled set; 31 additional settled games are included.
- Evidence: `docs/nhl/2026_moneyline_favorites_pricing_analysis_2026-10-17.md`;
  `artifacts/analysis/nhl/moneyline_favorites_pricing_2026-10-17/`;
  frozen parent receipt
  `artifacts/operational/nhl/daily_runs/run_id=nhldaily_20261017T232609902832Z_68bc386f/parent_receipt.json`.
- Export identity correction: **COMPLETE**. The exporter now binds each V3
  and V2 candidate to its immutable retained model prediction source, keeps
  explicit home/away probabilities, derives the model selection from those
  probabilities, and records source path/hash plus model identity. V3's
  retained per-game row identity is deterministically derived from the
  source capture because that artifact has no native per-game identity; V2's
  native substantive prediction hash is preserved. Historical roles are
  CHALLENGER/REFERENCE before the October 14 cutover and PRODUCTION/SHADOW
  after it. Moneyline quote rows retain both HOME and AWAY prices per
  candidate/book, with `selected_side` and `quote_side` kept distinct.
- Verification: all 248 model rows match source probabilities and hashes;
  all selections agree with the home probability; 10,392 qualified Moneyline
  quote rows include 5,196 per side. The 120-game probability and BetOnline
  results are unchanged because the prior performance analysis already used
  the same retained ledger probabilities and chronologically bound prices.
  Fifteen focused exporter tests pass. Continue prospective paired pricing
  evaluation; do not promote models or choose thresholds from retrospective
  ROI results.
- Prospective favorite-band policy: **FROZEN 2026-10-17; prospective slate
  dates begin 2026-10-18**. Uses four fixed BetOnline no-vig favorite
  probability bands (50–55%, 55–60%, 60–70%, 70%+), with pick'em and missing
  pairs retained as explicit states. The fixed same-capture quote rule,
  chronology, denominators, grading, model-role transition, and ordinary daily
  artifact flow are documented in
  `docs/nhl/2026_moneyline_favorite_band_prospective_contract.md`.
  Historical baseline is exploratory only and is not used to choose bands:
  `docs/nhl/2026_moneyline_favorite_band_baseline.json`. Focused policy tests
  cover bands, pick orientation, odds conversion, quote pairing/chronology,
  disagreement direction/magnitude, and the V3/V2 role cutover. Continue
  prospective paired grading using existing daily/reconciliation evidence;
  do not add an acquisition lane or use these tiers as betting filters.
- **WATCH, 2026-11-12 (operator: "Yes, record it"): edge side vs the model's
  own favorite.** V3 production, 177 settled 2026 games (10-14..11-11), the
  side where the model is above the median same-book no-vig market, graded
  at $10 and that side's no-vig price (`tmp/ml_gap_fav.py` on the
  cross-market grade packages). Edge side is the model's favorite: 89-57,
  market expected 83.2 wins, +$88.8. Edge side is the model's underdog:
  9-22, market expected 12.3, -$78.3 (gap 5+: 2-5). Every gap-10+ game so far
  was a model favorite: 15-8, market expected 13.0, +$29.4. Season Brier:
  model 0.2269, market 0.2255 (tied a week earlier). Operator working rule
  for the "ml 10+ gap" plays: take the edge side only when it is also the
  model's favorite. 31 underdog games is small; regrade at the 11-28 weekly
  review alongside the model-version split.
- **WATCH, 2026-11-13 (operator: "Yes, add the flag"): goalie flag in the
  input watch.** The model has no goalie input; the operator's check before a
  moneyline play is whether a backup starts and on which side. The input watch
  now lists each game's projected G1 (NHL.com lineup capture, P2.47) against
  each team's starts leader, a backup being under 40% of the team's starts
  (capture contract "Goalies in the input watch"). The reads ("pass" on a
  backup favorite, "model side stronger" on a backup underdog) are the
  operator's judgment, not measured. Replay on 11-12 (posted for 8 of 10
  games): backup favorites COL (lost), NJD (won), TBL (won), BUF (lost);
  backup underdog TOR (MIN won). Grade the flagged games at the 11-28 review:
  model-favorite record with and without a projected backup, against the
  market's no-vig price.
- **Season goalie check, 2026-11-13 (operator: "Yes, run it").** V3, 188
  settled games 10-14..11-12, actual starters (official start flag); a start
  is a backup when that goalie had under 40% of the team's earlier starts
  (first 5 team games and leaders under 3 starts count as usual)
  (`tmp/ml_goalie_check.py`). Model favorites: neither team on a backup
  96 games, favorite won 67% (model 62%, market 58%); favorite on a backup 30,
  won 63% (model 58%, market 55%); underdog on a backup 39, won 56% (model
  63%, market 58%); both on backups 23, won 48% (model 62%, market 59%). The
  market moved little for backups (55-59% throughout). Edge on the model
  favorite, $10 at no-vig: neither +$115.3 (54-28), favorite backup +$19.9
  (13-9), underdog backup -$23.7 (18-15), both -$35.6 (6-8). No large goalie
  effect; samples of 23-39 games carry about +/-15-20pp on a win rate. The
  flag's reads ("pass" on a backup favorite, "model side stronger" on a
  backup underdog) are not supported: backup favorites did fine and favorites
  facing a backup did worse. Regrade at 11-28. Operator: "Yes, neutral
  wording": the flag now names the side starting a backup, with no advice.
- **What moved the 11-12 lines (2026-11-13, operator: "dig into those").**
  No-vig bet-side price by capture (`tmp/ml_move_trace.py`, 26 books) and
  regulars (4+ of the last 5 games) missing from each team's official 11-12
  lineup. Utah (bet 11:15 ET): 52% at 08:48, 51% at 11:33, 46% at 14:33 ET,
  every book together; Utah, on a back-to-back, played without Cooley,
  Guenther, Schmaltz and DeSimone (NHL.com status report: Cooley out,
  Guenther upper body, Schmaltz game-time decision); St. Louis had Parayko
  back. Lost 1-0. Tampa Bay: 51% through 14:33 ET, 47.5% at 18:47 ET; Point
  and Cernak listed out in the 14:34 ET capture, Cirelli projected on F1 but
  did not play (late scratch); Hildeby in goal. Won 3-1. Colorado: drifted
  52% to 48% all day; no regular missing; Wedgewood in goal; Greig back for
  Ottawa. Dallas: flat 61% until the close, 59%; Morrissey back for Winnipeg.
  Boston and New Jersey: flat. Skater injuries to top players, not goalies,
  made the big moves; the moneyline model reads team rates and sees no
  lineup. The 11-12 article covered St. Louis at Utah only after our last
  14:34 ET capture.
- **Regulars-out flag (2026-11-13, operator: "Yes, add it").** The input
  watch's goalie table now lists each team's top 6 forwards and top 4
  defensemen by ice time (4 of the last 5 games) missing from the projected
  lines, with the article's injury note (capture contract "Goalies in the
  input watch"). Ranking all skaters together put star forwards behind
  defensemen (Point tenth), so forwards and defense rank separately. Replay
  of 11-12 from the captures then available: NJD Pesce D2 (ill),
  Siegenthaler D4; TBL Point F5 (lower body); TOR Tanev D4 (scratched);
  St. Louis at Utah not posted. The later 11-12 article (saved in the 11-13
  08:49 ET capture) gives Utah Cooley F3 and Guenther F4 (upper body);
  Schmaltz was projected in and is not flagged, and Cirelli's late scratch
  cannot show. Information only; grade at 11-28 whether favorites with a top
  regular out underperform their market price.
- **Morning vs later moneyline prices (2026-11-13, operator: "Yes, measure
  it"; question: keep morning wagers or wait for lineup news).** V3, 188
  games 10-14..11-12; median no-vig price on the model's favorite in each
  capture window (ET: morning 08-11, midday 11-14, afternoon 14-17, close =
  last capture before the start; 5+ books), odds start times matched within
  3 hours (`tmp/ml_timing_check.py`, rows `tmp/ml_timing_rows.csv`). Edge on
  the favorite, $10 at that window's no-vig price. Same 169 games with a
  morning price: bet at the morning price +$89.2 (131 bets, 80-51, market
  expected 74.3) vs at the close +$29.1 (132 bets). Morning-to-close move on
  the favorite: mean +0.03pp (sd 1.65); 1pp+ against 21%, for 20%; 3pp+
  against 5%, for 4%. News moves both ways about equally, the edge survives
  to the close in 96% of games, and later prices were not better: the market
  moved toward the eventual winner, so the morning price was worth more.
  Windows with fewer captures cover different days (afternoon 137 games,
  -$27.7) and are not comparable to each other; on the 91-92 games with both,
  morning -$11.5 vs afternoon -$17.2. Reading: keep morning moneyline wagers
  with the news risk accepted; the input watch's goalie and regulars-out
  table is a glance before betting, not a reason to wait. One month of games;
  regrade 11-28.
- **Favorite results by edge size (2026-11-14, operator: "moneyline edges
  are typically thin and ones that are not I'm suspicious of"; "Yes, add it"
  to the 11-28 regrade).** V3, edge on the model's favorite, 10-14..11-12
  rows of the season goalie check (`tmp/ml_goalie_check_rows.csv`), $10 at
  the check's market price. Edge points (model minus market): 0-2 29 bets,
  16-13, 55% vs market 57%, ROI -3%; 2-5 48, 33-15, 69% vs 57%, +21%; 5-10
  50, 27-23, 54% vs 57%, -7%; 10+ 24, 15-9, 62% vs 57%, +8% (15-10 with
  Vegas 11-13). The market sits near 57% in every band; larger gaps come
  from the model rating the favorite higher (58% to 69%), the shape model
  overconfidence would take, but each band's win rate is within about 7-10
  points of noise. No filter change. At 11-28: regrade by band through
  11-27 (add the 11-13..11-27 games), and compare the station's edge
  minimum (operator uses 0.1 to block negative edges) and the "ml 10+ gap"
  search against the bands.

### P2.8 Evaluate SOG production versus D10/D20 fixed blends

- Status: **CLOSED 2026-11-29 — superseded** (operator "Yes, close them"). Both
  fixed blends were retired 2026-11-16 (P2.59, operator "Retire all twelve"):
  paired log loss vs V2 at 1.5 was +14.77 (25/75) and +17.57 (50/50) x1000,
  worse every week, so the production-vs-blend comparison has nothing left to
  run. Captures and grades kept. Prior status: **ANALYSIS COMPLETE — descriptive
  paired prospective evaluation**.
  The corrected full-window export contains 5,295 exact common candidate-line
  rows across production D10, D10/D20 25/75, and D10/D20 50/50, from October
  10–17. All three probabilities and expected counts were checked against
  their retained prediction ledgers, with strict feature-cutoff/prediction/
  scheduled-start ordering. The settled population is 3,843 line rows / 1,281
  player-games; 1,452 rows / 484 player-games remain unresolved, and no
  explicit nonparticipating status is present in this common population.
- Results: the 25/75 blend has Brier 0.14717, log loss 0.45441, selected-side
  accuracy 78.48%, and player-game count MAE 1.0202; production has 0.14961,
  0.46396, 78.17%, and 1.0331, respectively. The 50/50 blend is slightly
  behind 25/75 on Brier, log loss, and count error, but has marginally higher
  selected-side accuracy. Both blends improve Brier/log loss on five of seven
  settled dates and worsen both on October 11 and October 16. The 25/75 blend
  is the primary prospective challenger; 50/50 remains the comparator. No
  production authority or scoring behavior changes.
- Pricing: fixed BetOnline model-selected-side quotes cover 700 settled
  candidate lines where all three arms have quotes. Descriptive one-unit ROI
  is -6.47% production, -6.22% 25/75, and -6.52% 50/50. Quote coverage is
  incomplete, and these correlated line-level returns are not an independent
  wager sample. No alternative bookmaker price was substituted.
- Separate A/B/C/D/G cold-start metrics are retained; they have different
  populations and are not ranked against the primary paired trio. The frozen
  export leaves three October 10–11 player-games (nine line rows) unresolved
  even though the earlier fixed-blend grade package contains settled labels;
  primary metrics honor the full-window export, and the source-coverage
  mismatch remains for follow-up.
- Evidence: `docs/nhl/2026_sog_paired_blend_evaluation_2026-10-17.md`;
  `artifacts/analysis/nhl/sog_paired_blend_evaluation_full_window_2026-10-17/`;
  compact machine-readable summary `docs/nhl/2026_sog_paired_blend_evaluation_2026-10-17.summary.json`;
  reproducible reader `backend/nhl/scripts/evaluate_nhl_sog_paired_blends_full_window.py`.
- Coverage now validates selected-side quote chronology across all retained
  books; fixed-book ROI remains a BetOnline-only descriptive comparison. The
  unfiltered paired dataset and detailed CSV tables remain generated local
  outputs and are not staged for Git.
- Next: retain the paired captures through more slates and resolve the three
  outcome-coverage discrepancies from existing official evidence before any
  retrospective re-grade. Do not promote from this short, correlated sample.

### P2.18 Restore the failing NHL test baseline

- Status: **RESOLVED 2026-10-18**. `./bin/python -m pytest -q backend/nhl/tests
  backend/tests/test_nhl_*.py` now gives 1 failure (P2.14), 1119 passed, in the
  main checkout. All 25 were test-side; no production code changed.
- Stale expectations (the contract moved, the test did not):
  - Daily lane containment, reuse preflight (1): `79ef060c` moved roster
    reuse verification from `cmd_daily` into the roster lane after prior-date
    certification. The test now proves a tampered reuse fails before the
    roster child runs and the receipt is `FAILED_BLOCKING`.
  - Scheduler guard repair (8) and mainline intraday refresh (1): `79ef060c`
    and `e4cdee47` put prior-day certificate and current-roster gates ahead
    of the paid-attempt claim, so every fixture failed at the gate. Tests hold
    those gates satisfied. `test_unwritable_claim_fails_closed` had been
    passing for the wrong reason (the gate, not the claim). The warn-only
    tests now assert the failure they cause.
  - Points HGB shadow (3): `c421f583` made official SOG, outcome timestamps,
    and home/away team ids required history inputs, and `79ef060c` made the
    reconciliation certificate require an admitted slate and official scores.
  - Points scoring lineage and player-history contract (2): `99284ff0`
    changed `export_points.sql`, so the frozen Phoenix identity correctly fails
    closed with `POINTS_FEATURE_CONSTRUCTION_HASH_DRIFT`. Daily scoring passes
    the approved `phoenix_shadow_attempt_missingness_v1.json` identity
    (`14547ae9`). Tests use that identity and assert the frozen default fails.
  - SOG cold-start observer (1): the observer now records
    `PRIOR_DAY_RECONCILIATION_CERTIFICATE_REQUIRED` and reads operational
    certificate and roster evidence.
  - SOG coverage summary (1): `4a7a98ca` requires a `line` on graded prop
    frames for push applicability.
- Environment- or data-dependent (made hermetic):
  - Daily lane containment (4) and game-date lineage orchestration (2): read
    the wall clock, so every 2026-09-24 fixture game had "already started";
    read the live authority file, which selects HGB since 2026-10-10 (making
    Points blocking); and ran the real Moneyline lane, which reads the research
    database and writes the operational cross-market tree. Tests now pin the
    slate clock and the reversible Phoenix authority and stub Moneyline as
    shadow-only.
  - SOG coverage builder (1): `build_sog` and the integrity verifier load the
    retained 2026-10-03 slate when it exists locally, so the fixture game set
    never matched. Tests bind the loader to the fixture game.
  - Identity reconstruction (1): counted live receipts (two later 2026-10-08
    runs landed in the window). Fixed counts come from the committed
    2026-10-08 ledger; live receipts must contain it and still verify (skipped
    when no local receipts exist).
- Real regressions: none found.
- Deferred: P2.19 (resolved 2026-10-19).

### P2.19 Make NHL tests independent of local operational artifacts

- Status: **RESOLVED 2026-10-19**. Found 2026-10-18 while resolving P2.18. In a fresh
  worktree (no ignored `artifacts/**`, no `backend/.env`) the same command
  gives 96 failures and 31 errors, for example `RETAINED_ROSTER` and
  `artifacts/operational/nhl/slates/2026-09-24` in daily lane containment,
  plus postgame staging sync and 2025 historical market recovery fixtures.
  The suite only means something on the operator machine.
- Fixed 2026-10-18 (`36ba3f0d`): `test_nhl_sep24_player_identity_acquisition_v1.py`
  leaked request-journal and response-cache environment variables pointing
  into its temp tree; later tests wrote there and recreated
  `nhl_identity_acq_*` in the repository root. The environment is now
  restored after each test.
- Fixed 2026-10-18 (`0228381e`): the PP-TOI integration test loads
  `backend/.env` itself, so it no longer skips silently when run alone.
- Fixed 2026-10-18 (`813c3a30`): `test_main_lock_failure_keeps_exit_zero`
  ran the live Points/Saves prediction-only observers. When real readiness
  evidence was present they read the database and wrote `VALIDATION_TEST`
  status files into `artifacts/operational/nhl/{points,saves}_prediction_only/status/`.
  Status-only no-ops remain from 2026-10-18 23:13 to 2026-10-19 00:05 UTC.
- Completion: for each test, commit a small fixture, build it in `tmp_path`,
  or skip with a reason when it needs retained operational evidence.
- Evidence 2026-10-19: in a fresh worktree (no ignored `artifacts/**`, no
  `backend/.env`, no symlinks) the suite went from 74 failures and 31 errors
  to 1,094 passed and 82 skipped. In the main checkout it still gives 1,176
  passed with no skips. After both runs the fresh worktree had no untracked
  or ignored files and the main checkout had no new files. All 105 failures
  came from missing ignored artifacts or `backend/.env`; none needed a DSN or
  a production-code change.
  - Built in `tmp_path`: daily lane roster reuse uses a small synthetic roster
    package (only the exact-hash test still needs the retained 2026-09-24
    package). The preseason Moneyline fixture also points `cli.ROOT` at a
    temp schedule. Before, the lane read the real 2026-09-24
    `raw_schedule_response.json`, so two tests failed `FAILED_BLOCKING`.
  - Offline env file: morning fixture-scenario runs (reconciliation order,
    Saves morning prerequisite) now pass `--env-file` with a placeholder DSN.
    Before, they read the operator's `backend/.env` and failed with
    `NHL_DATABASE_CREDENTIAL_MISSING_OR_EMPTY` without it. Fixture scenarios
    run no child commands.
  - Missing stub: the cross-market readiness source-failure test now stubs
    `require_slate_history_certificate`. Before, it verified the real
    2026-10-16 reconciliation package.
  - Synthetic inputs: Saves quote-capture-only tests and the generic loader
    hash-mismatch test.
  - Skipped by existence guard, with a reason naming the retained evidence:
    tests that pin hashes, counts or identities of retained request runs,
    reconciliation days, daily receipts, research packages, training exports
    or frozen model files under ignored `backend/nhl/models/**`. Staging sync
    loads its retained source only when present, so 22 of its 26 tests now
    run anywhere.

### P2.20 Keep captured games when one game misses its inputs or starts early

- Status: **RESOLVED 2026-10-18 for Points/Saves**. Operator rule: use what was
  captured for the rest of the slate; never fail a slate because one game
  started or one game is missing.
- Resolved (`da857c21`): reconciliation compared SOG and cross-market
  final-pregame cards to the slate's first puck, and rejected a cross-market
  card that excluded a started game. On 2026-10-16 (two games, 01:00Z and
  02:00Z) a capture at 01:00:58Z would have failed the whole slate. Cards are
  now checked per game. A partial cross-market card must cover the canonical
  slate minus its recorded started games. Grading stays bound to the full
  slate. `backend/nhl/tests/test_reconciliation_mixed_start_capture.py`
  reproduces 10-16. Retained cards for 10-09 through 10-17 still resolve.
- Already per game: prediction-only Points/Saves capture (`c64c0466` removed
  `WHOLE_SLATE_PRESTART_GATE_FAILED_PARTIAL_SLATE_FORBIDDEN`, the 10-16
  failure), Points/Saves reconciliation cards, daily-lane started-game
  skipping, SOG observer and cross-market capture.
- Resolved (`1742d5b4`): daily Phoenix Points and Saves input preparation
  raised `SCORING_INPUT_PARTIAL_SLATE` when one pregame game had no feature
  rows. HGB production Points failed the capture partition and
  `HGB_PRODUCTION_ELIGIBLE_GAME_COVERAGE_MISMATCH`. Each such game is now
  excluded as `NO_SCORING_INPUT_ROWS` in `input_excluded_games`, with
  `scored_game_ids`, in the lane inputs, the HGB capture receipt, and the
  production artifact. `eligible_pregame_game_ids` still means not started.
  The production artifact fails if its gap is not the capture's recorded
  exclusion (`HGB_PRODUCTION_CAPTURE_INPUT_EXCLUSION_MISMATCH`). Attachments
  and next-day HGB grading already work from the predictions present.
- Also fixed (`39111c2c`): the Phoenix-pinned lane tests from P2.18 let the
  HGB shadow lane resolve the research DSN and open a read-only snapshot.
  No operational artifacts were written by them.
- Resolved (`0ebd1bbd`): the legacy SOG production reference grader
  required predicted games to equal the receipt's eligible games. Predicted
  games must now be a subset; eligible games without predictions are graded
  as missing identities and listed in `eligible_games_without_predictions`.

### P2.21 Grade predicted players who did not dress as non-participants

- Status: **RESOLVED 2026-10-19 — applies to reconciliations from now on**.
  On 2026-10-18 all 348 unresolved SOG rows (20 player-games) and all 87
  unresolved Points rows were predicted skaters on active rosters,
  `ACTIVE_ROSTER_UNCONFIRMED` at prediction time, who appear in neither
  official box score. Both box scores list 18 dressed skaters per team, and a
  name check found no identity mismatch. They did not dress.
- `9517c1d5`: when a final game's official box score lists dressed skaters
  for both teams, an absent predicted skater grades as `NO_APPEARANCE_UNGRADED`
  (SOG) or `NONPARTICIPANT_UNGRADED` with `NOT_IN_OFFICIAL_LINEUP` (Points).
  Games without that evidence stay unresolved. The performance summary keeps
  confirmed non-participants out of `unresolved`, as it already did for Saves
  non-starters.
- 2026-10-23 follow-up: the production SOG reference and the HGB Points grade
  rebuilt for P2.27 grade the latest pregame run directly against the official
  skater outcomes, and had not reused this rule, so the 10-22 summary showed
  342 SOG and 173 HGB "unresolved" rows that were players who did not dress
  (W/L unaffected). Both now apply `_official_lineup_absences`: SOG through
  `_sog_outcomes` (`NO_APPEARANCE`, counted as `not_gradeable`), HGB by
  appending the absences as `NOT_IN_OFFICIAL_LINEUP`, which the HGB grader
  counts as non-participants. Tests in
  `test_nhl_production_sog_per_game_source.py` and
  `test_nhl_points_hgb_shadow.py`.
- `34d189d2`: the resilient SOG population had never graded a row. Its path
  passed `PARTICIPATED` outcomes to a grader that grades only `APPEARED`, so
  all 1,587 resilient SOG rows on 10-18 were unresolved. It now matches the
  main card (972-267 on 10-18).
- Retained packages are immutable and keep their original grades; the
  10-18 package is the regression fixture
  (`backend/nhl/tests/test_reconciliation_official_lineup_absence.py`).
- Restated 2026-10-19 (`6974c1a0`, phase restatement V4): every retained
  package's unresolved SOG and Points rows were predicted skaters absent from
  complete official box scores (SOG 09-20 through 10-18, Points 10-01 onward).
  V4 restatements now sit beside 27 of 28 packages in
  `postgame_reconciliation/learning_restatements/<slate>/`. They re-grade SOG
  and resilient SOG from the sealed rows and official skater outcomes and
  reclassify Points absences. Changes versus the sealed packages: 39,954 SOG,
  4,326 Points, and on 10-18 1,587 resilient SOG and 87 resilient Points rows.
  No settled grade changed (the restatement refuses otherwise), all 28
  package manifests were unchanged, and Saves, Moneyline, and puck line
  match V3 wherever V3 exists.
- Readers (`a72fd39f`, 2026-10-19): `backend/nhl/reconciliation_grades.py`
  resolves a package's `graded_sog`/`graded_points` (and resilient) files to
  its verified V4 restatement. The all-candidate export, SOG paired-blend
  evaluation, prediction-evidence research, and Points market-loss analysis
  use it, as do the daily prior-day counts and performance summary. Model
  learning reads official outcomes, not these files.
- Deliberately unchanged: frozen single-package reproductions keep their
  sealed inputs — the 2026-10-14 consideration-funnel validation (asserts the
  original grade states), the 2026-10-14 near-zero-edge analysis, and the SOG
  coverage reconstruction (binds the grade file hash into its identity).
- Past performance summaries are not rebuilt: the operator's aim is accurate
  inputs for future research and learning. 2026-10-18 already has a V4
  summary (revision 2) from the 2026-10-19 10:30 ET daily run.
- 09-26 restated 2026-10-19 (`6ca4e7f4`): that 14-game preseason slate had no
  Moneyline or puck line card, so those grade files were header-only and the
  restatement failed on the missing `game_type_code`. Empty lane files now
  pass through; the 09-26 V4 restatement re-grades its 4,971 SOG absences and
  applies the standing Saves labels (741 rows) it never received. All 28
  retained packages now have a V4 restatement.

### P2.22 Retain official responses when the daily shot-attempt check fails

- Status: **RESOLVED 2026-10-19 (`6c27c398`) — natural failure acceptance
  pending**. A failing game's official box score and play-by-play are now
  written beside the run's attempt diagnostic and listed with hashes and the
  failure reason under `failed_source_responses`. Original finding: The 2026-10-19 daily run's
  `seed_skater_logs_for_date.py` failed play-by-play reconciliation for
  2026-10-18 game `2026020135` (`ATTEMPTS_PBP_PLAYER_SOG_RECONCILIATION_FAILED`).
  The overnight official responses retained by postgame acquisition reconcile
  exactly (48 box-score SOG, 48 play-by-play on-goal events, every player
  matching), and all 72 existing attempt values were preserved, so no data was
  lost. The daily run opens no request journal, so the failing 13:23 UTC
  responses were not retained and the cause (likely a stat revision or bad
  response) cannot be shown.
- Completion: retain the official box score and play-by-play responses the
  daily seed used whenever reconciliation fails, without changing attempt
  semantics.

### P2.23 Reconcile slates that have several daily snapshots

- Status: **CLOSED 2026-10-22 — natural evidence**: the scheduled 14:30Z run `nhldaily_20261020T143006820009Z_8c42901a` built the 2026-10-19 package (`b42188dd…`, CERTIFIED_FINAL) and finished READY; the four-run 10-20 and 10-21 slates reconciled (`01d6fdcf…`, `90c03e26…`, all five resilient lanes FULL); no `RESILIENT_SOG_SOURCE_READINESS_EVIDENCE_CONFLICT` since. Original finding follows. The
  2026-10-20 morning NHL daily run
  (`nhldaily_20261020T135818903703Z_5b530bdc`) failed blocking with
  `PRIOR_DATE_SCHEDULE_CERTIFICATE_INVALID`. No 2026-10-19 reconciliation
  package existed, so it was the first run since 2026-10-18 (`79ef060c`) to
  reach the prior-day schedule check. It also broke the operating rule that a
  slate keeps up to four timestamped daily snapshots. There were two defects:
  1. The schedule check (`postgame_learning._retained_schedule_game_count`,
     and `reconciliation_certificate.verified_empty_schedule` for empty
     days) hashed the file bytes. `import_schedule_today` records the hash
     of the compact, key-sorted JSON but writes the file indented, so every
     retained day from 10-12 to 10-19 mismatched. The checks now share
     `schedule_hash_matches`, which accepts either form, the same rule as
     `daily_capture.load_canonical_slate`.
  2. 2026-10-19 had four daily runs with rosters `5fa1…`, `e3a8…`, `17e9…`
     and `34c0…`. The MIDDAY SOG package (roster `e3a8…`) and the
     FINAL_PREGAME package (`17e9…`) were listed by later runs whose rosters
     differed. `_resilient_cross_market_grades` required equality and raised
     `RESILIENT_SOG_SOURCE_READINESS_EVIDENCE_CONFLICT`. Every overnight
     cross-market capture from 05:00 UTC failed with it (exit 5); the first
     attempts were refused connections. The check now accepts any roster
     capture verified for the slate and records the package's own roster.
     A certificate mismatch or an unverified roster still fails closed.
- Evidence: read-only discovery over the real 10-19 receipts raised the
  conflict before the fix and passes after it. The 10-12, 10-18 and 10-19
  schedules all verify. New tests are in
  `test_resilient_cross_market_grading.py` (accepted snapshot; unverified
  roster still fails) and `test_postgame_learning_missing_prior_final.py`
  (importer form verifies; changed bytes still fail). The no-prior-games
  fixture in `test_nhl_postgame_learning.py` now writes the importer's
  form. NHL suite: 1,098 passed, 82 skipped in a fresh worktree.
- Next: rerun the NHL daily. It should build the 2026-10-19 package and
  continue to the 2026-10-20 slate.

### P2.24 Remove slate-wide and single-snapshot assumptions added 2026-10-18

- Status: **FIXED 2026-10-22 — all nine findings, the walk-forward and the
  three D follow-ups are done; C, D and E await their first real case**. Natural evidence (checked
  2026-10-22): A — later polls used post-puck roster captures (10-20 23:09Z,
  10-21 23:41Z) as VERIFIED with no failures; B — 10-20 Moneyline graded games
  141–145 from the 19:00Z REFRESH and 146–151 from the 23:11Z partial REFRESH
  (FULL, 22 rows); F — schedule snapshots kept per fetch. C, D and E (off day,
  void games, postseason) have had no real case yet. Fixed: `40ace9ff` (A),
  `7afc7f07` (B), `efaaffb4` (F), `3151be95` (G, H, I), `4e11c95e` (E),
  `6e664567` (C), `cfaf2d6f` (D). Verification:
  - A, F, G, I and E have unit tests that fail on the old code.
  - B and H rest on read-only real-data replays of the 10-17, 10-18 and
    10-19 reconciliations. On 10-19, games 139/140 now grade from the 23:24
    refresh, the two `strictly_prestart` exclusions are gone, and all lanes
    stay FULL. 10-17 and 10-18 are identical to before, with no aborts.
  - A replay caught an SOG conflicting-tie abort introduced by G (the same
    row hashed differently by two discovery paths); it was fixed before
    commit.
  - C and D have no real case yet. Tests built on fixtures fail on the old
    code and pass now: an off day gives every resilient lane FULL coverage
    (was EMPTY), and PPD, SUSP and CNCL each certify the played games (was
    `ADMITTED_GAMES_NOT_OFFICIAL_FINAL`). A played game still in progress
    still waits as NOT_FINAL. Read-only replays of the retained 10-17, 10-18
    and 10-19 reconciliations through `_resilient_cross_market_grades` match
    main exactly (grades, lane coverage, index hash). The full NHL suite
    passes in the worktree and against the main checkout's retained data.
  - C fix: `reconciliation_certificate.certificate_identity` is the one
    certificate identity (package manifest, or the retained empty
    schedule's hash for an off day); `verify_prior_day_certificate`
    re-verifies either kind.
  - D fix: the acquisition reads `gameScheduleState`. On a void game it
    keeps that run as a `NHL_SCHEDULE_STATE_PROBE_V1` probe and re-acquires
    for the played games. The played set then binds the journal, receipt,
    local spine, `nhl.games` check, official fetch, collectors
    (`NHL_SCHEDULE_VOIDED_GAME_IDS`), package (`schedule_voided_games.csv`),
    certificate (`voided_game_ids`), cross-market prior-day checks and every
    grading lane.
  - D follow-ups:
    1. **Fixed 2026-10-22.** A day on which every scheduled game is void
       used to stop with `ALL_SCHEDULED_GAMES_VOID_REQUIRES_REVIEW`. The
       probe receipt now records `all_scheduled_games_void`, the
       acquisition returns `ALL_SCHEDULED_GAMES_VOID`, and the day is
       certified as `VERIFIED_ALL_GAMES_VOID` from that probe, like an off
       day with no package. Prior learning, the daily run, the resilient
       source checks and the cross-market prior-day check accept it.
    2. **Fixed 2026-10-22.** A spine game missing from the official schedule
       for its date is void as `MOVED` only if its own official box score
       (one probe request) gives another date; otherwise it still fails
       closed. The binding re-verifies it from the hash-bound probe.
       Tests (fixtures, both cases and their tamper checks):
       `backend/nhl/tests/test_prior_day_void_games_reconciliation.py`
       `AllVoidAndMovedGameTests`. The read-only replay of 10-20 to 10-22
       is unchanged.
    3. **Fixed 2026-10-22 (`af834d39`).** The daily pipeline's prior-date
       seeding (`cli.py` phase A) now passes the certificate's
       `voided_game_ids` to the goalie and skater seeds, roster refresh and
       shift charts as `NHL_SCHEDULE_VOIDED_GAME_IDS`, so a suspended game's
       partial box score does not reach history tables. Test:
       `backend/nhl/tests/test_prior_day_voided_env.py`.
  - Operator decision for D (2026-10-20): predictions for postponed,
    suspended or cancelled games are void and never graded, the way books
    cancel wagers placed on them. The rescheduled game gets fresh
    predictions on its new date. Reconciliation should leave such games out
    of the admitted set with a recorded reason (from the official schedule's
    `gameScheduleState`: PPD, SUSP, CNCL) and certify the played games. Three read-only reviews checked the 2026-10-18 commits
  (`e4cdee47`, `79ef060c`, `46f879a3`, `e6a9f976`, `f593daec`, `41b66d64`)
  against the operating rules. Those rules are: up to four timestamped
  snapshots per slate, all kept as research evidence; pregame judged per
  game; reconciliation first at the morning run; fail closed only for
  integrity problems. 79ef060c restored reconciliation-first (after
  142b2619 moved roster capture ahead for about 72 minutes). It also added
  gates that reuse the slate-wide `strictly_prestart` validator (7724f74d,
  09-24) and assume full slates.
- Findings, each with code location and evidence:
  - **A. A post-first-puck roster capture fails the slate (live 10-17 and
    10-19).**
    - `reconciliation_certificate.require_slate_roster_observation` tries
      only `observations[-1]`. `verify_roster_observation_reuse` requires
      `strictly_prestart`, which means before the slate's first puck.
    - On 10-19, the 23:22Z capture made all 19 later cross-market captures
      and the SOG/Points/Saves observers fail. Reconciliation skipped that
      run's receipt (two `strictly_prestart` exclusions in
      `reconciliation=b42188dd…`), dropping the REFRESH package for 139/140.
    - Fix: judge each capture per game against that game's start.
  - **B. Partial-slate packages fail full-slate coverage checks.** Moneyline
    production must cover all games (`RESILIENT_MONEYLINE_PRODUCTION_IDENTITY_INVALID`,
    re-raised, so the whole reconciliation would abort). Puck Line is
    silently skipped. Both are exposed once A is fixed. Fix: compare
    against the games pregame at that run.
  - **C. A zero-game prior day empties resilient grading for the next
    slate.** The receipt's `VERIFIED_EMPTY_SCHEDULE` certificate has no
    package path, so every receipt is skipped. First real case: the
    Christmas break.
  - **D. A postponed or suspended prior-day game blocks the morning run.**
    `validate_final_slate` requires every admitted game to be FINAL, and the
    admitted set comes from `nhl.games` without a status filter. The
    morning run then stops on `PRIOR_DAY_RECONCILIATION_BLOCKING:NOT_FINAL`.
    No PPD handling exists.
  - **E. A postseason prior day.** The cross-market prior-day query selects
    `game_type = 2` only. It then raises
    `CROSS_MARKET_PRIOR_DAY_DATABASE_SCHEDULE_MISMATCH`.
  - **F. A later failed schedule fetch overwrites the good schedule.**
    `import_schedule_today` rewrites `slates/<date>/slate_health.json` as
    FAILED, so the next morning stops. Schedule snapshots should be kept
    per timestamp, like roster captures.
  - **G. The SOG daily-receipt path never finds a CAPTURED observer
    status.** Zero of 14 linked statuses from 10-15 to 10-19 were CAPTURED.
    The listing run's `ended_at_utc` also overwrites the observer's durable
    time, which applies the package-wide pregame test. The 10-18 MIDDAY SOG
    package was lost.
  - **H. Points/Saves orchestration path uses the same roster-equality rule
    as the fixed SOG check.** It would abort the reconciliation. Latent.
  - **I. One post-start row in a prop package aborts the slate.**
    `POST_START_PREDICTION_PRESENTED_AS_PREGAME` is re-raised. It should
    exclude that row only. Latent.
- Walk-forward 2026-10-20 (10-13 to 10-19). Read-only replays of resilient
  grading on current main against each retained package, plus captured
  observer packages counted against graded rows:
  - **Grading dropped nothing captured.** Every game with a capture was
    graded. Graded rows are about half of captured rows where two snapshots
    (MIDDAY and FINAL_PREGAME) predicted the same identities; the latest
    pregame snapshot wins. Single-capture days match exactly (10-17 SOG
    11,262; 10-18 Points 300, Saves 117). Replays show no aborts.
  - **One recoverable gap.** On 2026-10-17, Moneyline and Puck Line graded
    0. The package records `NO_IMMUTABLE_CROSS_MARKET_SOURCE` because the
    older path wanted a full-slate final run. A late REFRESH package did
    capture 4 of the 14 games pregame, and current per-game grading selects
    those 8 Moneyline and 4 Puck Line predictions. **Recovered 2026-10-20**
    (operator-approved): `learning_restatements/2026-10-17/restatement=4d2d3acac693ff25b176`
    holds 4 production, 4 shadow and 4 Puck Line grades for games
    2026020131–2026020134, all from the REFRESH package, all
    `REGULAR_SEASON_GRADED`. The sealed package manifest is unchanged.
  - **Capture gaps that cannot be recovered.** Predictions cannot be made
    after the fact. The Points/Saves observers refused partial slates
    (`WHOLE_SLATE_PRESTART_GATE_FAILED_PARTIAL_SLATE`) until `c64c0466`
    (10-18 10:23):
    - no Points on 10-16;
    - no Points or Saves on 10-17 (19 refusals per lane);
    - partial refusals on 10-13 and 10-15.

    Daily runs also failed from 10-14 to 10-18, on governed authority/roster
    acquisition and transient database connection errors. On 10-19 the late
    snapshot's roster gate failed the observers (fixed by A).
  - **Resilient grading before 10-18 has no readiness evidence.** That
    certificate/roster binding was first written on 10-18
    (`READINESS_EVIDENCE_MISSING`,
    `PARENT_CERTIFICATE_ROSTER_LINKAGE_MISSING`). The legacy grades in those
    packages cover the captured predictions, so this is not a loss.
  - **Noise.** Failed observer captures with no roster record proof notes
    such as `observation_summary.json` not found (56 on 10-19). These are
    harmless.

### P2.25 Review NHL season rollover before the 2027-28 season

- Status: **CLOSED 2026-10-22 — one season rule and an authorized-season
  list** (operator-chosen option B). Found 2026-10-20 while fixing P2.24 E:
  production code pinned season 2026 in paths, queries, gates and metadata,
  so a new season would silently find nothing.
- Fix: `backend/nhl/game_phase.py` now holds `season_for_date` (July rule),
  `season_for_game_id`, `AUTHORIZED_SEASONS = {2026}` and
  `authorized_season_for_date`. Every production site derives its season
  from the slate date and requires it to be authorized; anything else fails
  with `NHL_SEASON_NOT_AUTHORIZED:<s>`. The P2.24 E inline rule and five
  other copies (`cli.infer_nhl_season_from_date_yyyy_mm_dd`, which used
  September, `reconciliation_certificate`, `import_schedule_today`,
  `refresh_players_and_roster_today`, `import_roster_today`) now call the
  shared helper.
- Scope: the 60 pinned sites in the 16 files the scheduled jobs reach (traced
  by imports from the three NHL LaunchAgent entry points, `backend.nhl.cli`
  and the reconciliation script), plus four prior-season pins found on the way
  (SOG cold-start observer's 2025/2024 history, now season−1/season−2).
  Converted: `postgame_reconcile/core.py`, `cross_market_shadow/core.py`
  (`SEASON` constant removed; the activation record must match the run's
  season), the Points and Saves quote-capture and shadow cores,
  `prediction_only/core.py`, `performance_summary.py`,
  `postgame_learning.py`, `sog_attachment_integrity.py`, and the mainline
  observer, morning orchestration (allowed `{2025, 2026}`, now the
  authorized list), reconciliation, SOG observer, HGB scorer and coverage
  reconstruction scripts.
- Deliberately unchanged: frozen model artifacts and training data
  (`evaluation_season=2025` paths, the pinned 2025 cross-market spine), two
  module docstrings, a recorded 2026 redirect diagnostic, `--season`
  defaults of manual backfill scripts (the daily graph always passes the
  season), and about 157 sites in dated one-off validators, rehearsals,
  research and analysis scripts that are not on the production path
  (including the unused `sog_shadow` and `sog_quote_capture` cores).
- Verification: `backend/nhl/tests/test_season_naming.py` (date and game-ID
  rules, 2027-04/06 stay 2026, a 2027-10 slate fails loudly in reconciliation
  and cross-market status, this season's paths unchanged); 599 NHL package
  tests and 659 `backend/tests/test_nhl_*` tests pass. Read-only replay on
  old and new code of sources, FINAL_PREGAME run paths, production SOG
  grades (10-20, 10-21), cross-market status (10-21, 10-22), the 10-21
  certificate and the 10-22 roster check: identical.
- Rollover procedure (summer 2027): decide which models carry over or
  requalify, record the new season's cross-market activation, add the season
  to `AUTHORIZED_SEASONS`. Documented in the comprehensive capture contract.
- Convention (operator, 2026-10-20): an NHL season is named by its start
  year. A game's season is the first four digits of its game ID (for
  example `2026020141` is season 2026, type 02, game 0141). Games played
  January–June 2027 keep `2026`. The schedule's `season` field is
  `20262027`, and nhl.com shows "2026-2027". Where a game ID is available,
  derive the season from it. Otherwise use the date rule (July onward is
  that year's season). The hard-coded 2026 values are correct through June
  2027.

### P2.26 Scheduled per-game closing player-prop odds for CLV

- Status: **CLOSED 2026-10-22 (operator-approved) — staggered-slate evidence
  below**. LaunchAgent installed 2026-10-20 17:13 PT. On 2026-10-20, the 4 games still ahead after install
  (2026020148–151) each got one CLOSING snapshot 26.5–26.6 minutes before
  puck. Every event bound, with 2,229–2,360 prop rows each and 21 credits
  each. There were no binding failures, no stderr output, and no repeat
  requests (later runs logged `SKIPPED_ALREADY_CAPTURED`). The 7 earlier
  games had started before install. Captures land early in the window
  because the 5-minute cadence first enters it about 3.4 minutes in. The
  same evening the window was narrowed to 13-10 minutes and the LaunchAgent
  moved to every minute, so the first attempt lands about 13 minutes out and
  up to two retries still fit before 10. Before this, prop
  odds came only from manual daily runs with `--with-odds`. The median last
  pregame snapshot was about 3 hours before puck, and only 11 of 143 games
  since 10-01 had one within 15 minutes.
- The scheduler captures each game once, 13-10 minutes before its own start
  (phase CLOSING). Details are in the capture contract.
- Budget: 21 credits per bound game, about 150 a day on average and 336 at
  most on a 16-game day. The key had 92,358 remaining on 2026-10-20; the
  whole key burned 7,581 from 10-01 to 10-20.
  The Odds API plan refills 100,000 credits on the 1st of each month
  (operator, 2026-10-20). The current whole-key burn (~11,400 a month) plus
  CLOSING (~4,500) is about 16% of it.
- 2026-10-21 (first full day on the 13-10 minute window): 2 of 2 games captured
  at 12.8 minutes before puck, bound, 2,205 and 2,255 prop rows, later runs
  `SKIPPED_ALREADY_CAPTURED`. Both games shared one start time, so the close
  waits for a staggered slate (2026-10-22, 12 games).
- 2026-10-22 (first staggered slate, 12 games): checked at 00:33 UTC with
  `report_nhl_closing_odds.py --date 2026-10-22`, every game already due had
  exactly one CLOSING snapshot inside 10-13 minutes, across three separate
  start times: 2026020154–158 (23:00Z) at 12.6 minutes, 2026020159 (23:30Z)
  at 12.4, and 2026020160–161 (00:00Z) at 12.3. All 8 were bound
  (`CAPTURED_NONEMPTY`, 1,850–2,455 prop rows), and the LaunchAgent stderr
  log was empty. The remaining 4 games (01:00Z and 02:00Z) were not yet due;
  the operator closed the item on the 8 of 8.
- Done when a live day shows every game with a CLOSING snapshot 10-13
  minutes before puck (`report_nhl_closing_odds.py`) and no unexplained
  `MISSED_NO_CLOSING_CAPTURE` or binding failure. Met on 2026-10-22 for every
  game due at the check.

### P2.28 One-week 06:00 PT player-prop odds trial

- Status: **COMPLETE 2026-10-30** (trial ran slates 2026-10-23 to 10-29,
  operator-approved 2026-10-22). Question: is there an early-morning price
  advantage, or do later prices win, so automation can run at the best times
  for the operator's schedule? Open follow-ups awaiting the operator: the
  daily-run timing decision (P2.33) and removing the trial LaunchAgent
  (`launchctl bootout gui/501/com.proppadia.nhl.early-prop-odds-trial`; it
  logs `TRIAL_INACTIVE` and spends nothing until then).
- **Results, 2026-10-30.** Practical answer:
  - Sportsbooks: bet SOG picks as soon as they are published in the morning.
    The price on the model's SOG side gets worse through the day (from 06:00:
    +0.23pp by the morning run, +0.39pp midday, +0.41pp late, +0.45pp at
    CLOSING). Points has no timing effect (about 0 after midday). Saves has
    no lines before about 08:00 PT and covers 91-95% of games from about 11:00.
  - Prediction markets (Kalshi, Novig, ProphetX, Polymarket): wait. Prices on
    the model's side improve all day as spreads tighten (SOG -0.33pp by the
    morning run, -1.43pp late; Points -0.65pp, -1.09pp late); bet in the last
    hours before puck.
  - BetOnline: the SOG model side worsens by +0.30pp between 06:00 and the
    morning run, then stays put; Points improves slightly later (-0.19pp late).
  - 06:00 vs about 07:00: 06:00 has slightly better SOG prices on the model's
    side (+0.16pp worse by 07:xx at sportsbooks, +0.20pp at BetOnline; 3
    slates, 16 games) but thinner Points lines and no Saves, and no picks
    exist at 06:00 (the morning run starts 07:30). It adds nothing usable
    without moving the whole morning chain earlier.
  - Daily-run timing recommendation (not adopted; P2.33): keep the morning
    run, publish SOG soon after it; take Points and Saves from a midday run
    (11:00-12:30 PT); place prediction-market bets from a late pregame run.
- Trial coverage: an EARLY_TRIAL snapshot at 06:00 PT (13:00Z) on all seven
  slates, 47 of 48 scheduled games, 705 credits (15 per bound game). The one
  unbound game, TBL @ UTA on 10-24 (provider start 00:10Z), was unbound in the
  09:04 daily snapshot too; the CLOSING capture bound it. Each trial slate
  also has at least two daily (EARLY) snapshots; 10-29 has 07:36 and 14:12 PT
  plus 11 CLOSING captures. 10-23 has no CLOSING or afternoon snapshot.
- Detail (06:00 offer vs the same offer in each game's last MORNING
  snapshot, before 10:00 PT; MIDDAY, 10:00-13:59; LATE, 14:00+; CLOSING;
  change in implied probability, positive = worse for the bettor, 95%
  intervals clustered by game, 47 games):
  1. All sides. Sportsbooks flat: SOG +0.01pp (-0.02 to +0.05) at MORNING to
     -0.00pp at CLOSING; Points +0.01 to +0.05pp. BetOnline flat (within
     ±0.01pp). Prediction markets better later: SOG -0.24pp (-0.44 to -0.04)
     MORNING, -0.57pp LATE, -0.97pp CLOSING; Points -0.63pp MORNING, -0.92pp
     LATE, -1.32pp CLOSING. Moneyline flat everywhere (within ±0.13pp).
  2. Model side (production SOG and Points HGB, side from the slate's latest
     market-attachment run). SOG sportsbooks +0.23pp (+0.14 to +0.32)
     MORNING, +0.39 (+0.18 to +0.60) MIDDAY, +0.41 (+0.19 to +0.63) LATE,
     +0.45 (+0.26 to +0.64) CLOSING. SOG BetOnline +0.30 to +0.35pp at every
     later time. Points sportsbooks +0.10pp (+0.05 to +0.14) MORNING, then
     -0.01 to +0.02pp. Prediction markets on the model side: SOG -0.33,
     -0.63, -1.43, -1.97pp; Points -0.65, -1.00, -1.09, -1.45pp. The whole
     season (31 slates, all snapshot pairs) agrees: SOG model side at
     sportsbooks +0.14pp (+0.08 to +0.19), the opposite side -0.15pp.
  3. Coverage at 06:00. Every game has SOG and Points lines at sportsbooks
     and BetOnline, but only 75% of the sportsbook SOG offers and 84% of the
     Points offers posted by the morning run (60-70% of those seen late).
     About 3-6% of 06:00 offers are gone later. No Saves at 06:00 in any book.
  4. Coverage by time of day (all 2026 snapshots; line depth = players per
     game against the slate's most): SOG at sportsbooks 0.93 at 06:00, 0.96 at
     07:00, 0.99 from 08:00. Points 0.73 at 06:00, 0.77 at 07:00, about 0.83
     at 08:00-09:00, 0.92-0.95 at 11:00-12:00, 1.00 from 13:00. Saves at
     sportsbooks: none at 06:00, 14% of games at 07:00, about 55% at
     08:00-09:00, 91-95% at 11:00-12:00, every game from 14:00. Prediction
     markets list only part of a slate at any hour (50-90% of games) until
     the last hours.
  5. Season trend by week (all books): the gain from waiting on SOG grew from
     +0.01pp (week of 09-28) to -0.26pp (week of 10-26), driven by prediction
     markets; sportsbook prices did not drift.
- Regenerate: `./bin/python backend/nhl/scripts/analyze_nhl_odds_line_movement.py
  --as-of 2026-10-30 --through 2026-10-29` (read-only; no database or provider
  calls). Output `artifacts/analysis/nhl/odds_line_movement/2026-10-30/`
  (git-ignored): `trial_price.csv`, `trial_model_side.csv`,
  `trial_coverage.csv`, `coverage_by_time.csv` and the season tables.
- Limits: 7 slates and 47 games (MIDDAY exists for 20 games, LATE for 33);
  the 06:00 vs 07:xx split is 3 slates. Best price only, no size behind it.
  The model side comes from the slate's latest model run, which did not exist
  at 06:00. Daily snapshot times vary (MORNING was 07:12-09:42 PT).
  Descriptive only: a 0.4pp move is about 2 cents on a -110 price.
- Retained evidence before the trial (87 snapshots, 10-01 to 10-22, only 4 at
  06:xx): 06:00 coverage was about 80% of midday SOG and Points, the same as
  07:00, with no saves market until about 09:45 PT. Only about 5% of early
  offers disappeared later. Matched prices were slightly better later
  (all books, mean −0.2pp implied); on Kalshi, Novig and ProphetX early prices
  were worse on 55–65% of matched offers, consistent with spreads narrowing
  toward game time. Snapshots carry only the best price, not the size behind
  it, and the comparison averaged both sides of each line.
- Capture: `run_nhl_early_prop_odds_trial.py`, phase `EARLY_TRIAL` (see the
  capture contract). Budget about 21 credits per game, roughly 1,100–1,700 for
  the week.
- Done when the week is analysed: coverage and prices at 06:00 vs the morning,
  midday, late and CLOSING snapshots, per book group (sportsbooks, prediction
  markets, BetOnline), and on the model-picked side separately (whether the
  side the model likes moves against it later). Then uninstall the LaunchAgent
  (`launchctl bootout gui/$UID/com.proppadia.nhl.early-prop-odds-trial`).
  Analysis done 2026-10-30 (results above); the bootout awaits operator
  approval.
- **Line-movement study, scheduled for about 2026-10-30** (operator-approved
  2026-10-26; read-only; runs after the trial's last slate, 10-29). Operator
  observation behind it: early lines no longer seem to be the better deal they
  once were. Built on the odds snapshots each daily run stores (plus the 06:00
  EARLY_TRIAL snapshot), i.e. prices at times the operator can bet. CLOSING
  snapshots (10-13 minutes before puck) are excluded: that is not a market the
  operator can bet, and closing-line value is a separate topic. Scope:
  1. Price movement through the day, by hours before puck and per book group
     (sportsbooks, prediction markets, BetOnline): direction and size of the
     change in no-vig implied probability between a slate's run snapshots, and
     how often an earlier offer disappears or a new one appears.
  2. Movement on our models' side: for production SOG (HGB from 10-25, formula
     before) and Points HGB, whether the price on the model's side improves or
     worsens from the earliest to the later run snapshots of the same slate;
     by line, side and model-probability band. This answers "bet early or
     wait" for the side we would actually take.
  3. Moneyline: the same for production V3 and shadow V2 from the mainline
     cross-market captures (MIDDAY / FINAL_PREGAME / REFRESH).
  Inventory on 2026-10-26 (excluding CLOSING): 87 prop snapshots over 30
  slates (09-24..10-26), 06:00-18:00 PT, clustered near 07:00, 12:00 and
  15:00-16:00; 28 slates have 2+ snapshots and 18 have 3+. Snapshots carry
  only the best price, not size.
- **First results, 2026-10-26** (operator asked to run it now on the data in
  hand; rerun after 10-29 to add the full 06:00 week). Script
  `backend/nhl/scripts/analyze_nhl_odds_line_movement.py`, output
  `artifacts/analysis/nhl/odds_line_movement/2026-10-26/` (git-ignored;
  rerun the script). 83 non-CLOSING snapshots, 28 slates (09-29..10-26),
  about 196,000 earlier-vs-latest price pairs for the same offer (Novig's
  placeholder prices at or below -10000, about 1,600 rows, are dropped as no offer). Change in
  the offered price's implied probability, positive = worse for the bettor;
  95% intervals clustered by game:
  1. Sportsbooks: no drift. SOG -0.02pp (-0.04 to +0.00), Points +0.03pp,
     Moneyline +0.01pp; prices move up and down about equally often (about
     30% each, the rest unchanged). BetOnline the same. The 06:00-07:00 PT
     snapshots are no better or worse than later ones (-0.01pp). Early is not
     a better deal, and not a worse one.
  2. Prediction markets (Kalshi, Novig, ProphetX, Polymarket): later prices
     are better. SOG -0.53pp (-0.69 to -0.35), Points -0.58pp (-0.78 to
     -0.37); about half of offers improve and a quarter worsen, because spreads
     tighten (two-sided hold falls about 1.5-1.6pp). From the 06:00-07:00
     snapshots the gain from waiting is -0.74pp. Moneyline there is flat to
     slightly worse later (+0.11pp).
  3. Our models' side: production SOG at sportsbooks moves toward our pick
     (the price on our side gets worse by +0.11pp, +0.05 to +0.18, 96 games),
     so for SOG at sportsbooks earlier is marginally better. Points HGB: no
     move (+0.01pp, -0.05 to +0.08). At prediction markets both still improve
     later (SOG -0.69pp, Points -0.85pp). Moneyline points the same way as SOG
     (V3 side +0.20pp, -0.27 to +0.71; V2 +0.56pp, +0.12 to +1.00) but only
     33 games pair a model prediction with two snapshots.
  4. Offers that disappear later: 2-6% of earlier prop offers; 14% of
     Moneyline offers seen 10+ hours out.
  5. Trend by week: sportsbook prices stay flat; the prediction-market gain
     from waiting is growing on SOG (-0.27pp all books in the week of
     10-19 vs -0.06pp two weeks earlier).
  Practical reading: at sportsbooks timing barely matters (0.1pp is about
  half a cent on a -110 price); at prediction markets wait until midday or
  later; for our SOG side at sportsbooks a morning bet is slightly better
  than an afternoon one. Limits: best price only (no size); "latest" is each
  game's last non-CLOSING snapshot, usually midday to late afternoon PT;
  Moneyline sample small.

### P2.33 Daily NHL run timing: when to capture odds and publish picks

- Status: **CLOSED 2026-11-04 — installed and verified in natural runs.**
  The operator installed the schedule on 2026-11-03. On 2026-11-04 the Mac woke
  at 05:28. All three scheduled runs finished READY with their 8rain file
  written: `20261104T134504Z_bf7f0968` (daily
  `nhldaily_20261104T134506020106Z_373dbef4`, 05:45-05:49 PT),
  `20261104T163005Z_637a313f` (`…163007980075Z_82f0e004`) and
  `20261104T193005Z_e774d3b9` (`…193007485185Z_fbda88b6`). Summaries are under
  `artifacts/operational/nhl/scheduled_daily/2026-11-04/`. The jobs and the
  05:28 wake survived a macOS update the same morning.
  Still open: recheck the MLB clash before MLB resumes (below). Prior status
  follows.
- 2026-11-10 missed 04:30 prep and 05:45 run. The cross-market job
  (every 15 minutes, no `caffeinate`) started the 2026-11-09 reconciliation
  during a 30-second dark wake at 02:58 PT. The Mac slept mid-run; the roster
  refresh's database connection died and the process hung until 06:08
  (`server closed the connection unexpectedly`) with the reconciliation lock
  held, so the 04:30 prep and 05:45 run failed with
  `NHL_POSTGAME_RECONCILIATION_ALREADY_RUNNING`. The 06:23 tick reconciled
  2026-11-09; the prep and scheduled daily were rerun by hand at 06:46 (both
  READY; 8rain file and input watch written). Fix: the cross-market template
  runs under `caffeinate -i` and the install script now reloads it; the
  roster refresh connects with TCP keepalives. The operator reinstalls with
  `bin/nhl_install_schedule.sh`.
- 2026-11-06 missed 05:45 snapshot; morning prep moved to 04:30 (operator
  request). The 05:30 prep ran to 05:59 PT (about 25 minutes regrading
  2026-11-05, reconciliation `f4795d26f8a3a06c3a43`; usually about 4 minutes).
  At 05:45 the scheduled job saw the prep's `daily` running and logged
  `SKIPPED_MANUAL_DAILY_ACTIVE`. The active-daily check runs before the
  20-minute morning-prep wait, so the wait never applied. No EARLY odds
  snapshot or 8rain file existed until the 08:30 run. Fix: template
  `com.proppadia.nhl.morning-orchestration` now 04:30; the operator reinstalls
  with `bin/nhl_install_schedule.sh` and moves the repeating wake from 05:28 to
  04:28 (`sudo pmset repeat wakeorpoweron MTWRFSU 04:28:00`). Open (not done):
  reorder the scheduled job to wait for the prep before the active-daily check.
- Prior status: **DONE (code) — install pending the operator** (approved 2026-11-03:
  "I want the morning run to be earlier ... I'm usually up and running earlier
  than 8"). Morning prep 07:30 -> 05:30; `com.proppadia.nhl.scheduled-daily`
  at 05:45, 08:30, 11:30 local runs `daily --with-odds`, the cross-market
  capture and the 8rain export (`run_nhl_scheduled_daily.py`); the 06:00 trial
  job is retired. The operator runs `bin/nhl_install_schedule.sh` (the repo
  rule forbids writing to `~/Library/LaunchAgents`); rollback
  `bin/nhl_install_schedule.sh --rollback` restores the plists below from
  commit 85b3ccf2. MLB LaunchAgents are disabled for the off-season, so the
  05:30 and 08:30 MLB refresh slots do not conflict; recheck before MLB
  resumes. launchd does not wake a sleeping Mac: a 05:28 wake
  (`pmset repeat`, operator-only) keeps the 05:45 file on time.
  Deferred: confirm the first scheduled runs (summary.json READY, CSV written).
- Prior schedule (kept for rollback):
  - `com.proppadia.nhl.morning-orchestration`: 07:30 PT daily
    (`StartCalendarInterval` Hour 7 Minute 30). Prerequisites only; no odds.
  - Player-prop odds that feed the picks come from the operator's manual
    `daily --with-odds` runs (phase EARLY). On the trial slates the first ran
    07:12-09:42 PT, a second 12:06-14:46, sometimes a third 16:03-18:12.
    Market attachment uses the run's own snapshot.
  - `com.proppadia.nhl.mainline-cross-market-shadow`: every 15 minutes
    (`StartInterval` 900). Moneyline/Puck Line AUTO: FINAL_PREGAME when the
    first game is 20-75 minutes away, otherwise MIDDAY. The SOG prediction-only
    observer it calls picks MIDDAY at 12:00-12:30 ET (09:00-09:30 PT) and
    FINAL_PREGAME in the same 20-75 minute band.
  - `com.proppadia.nhl.closing-prop-odds`: every minute (`StartInterval` 60);
    one CLOSING capture per game 13-10 minutes before puck (closing-line value
    only).
  - `com.proppadia.nhl.early-prop-odds-trial`: 06:00 and 06:15 PT; trial
    over, logs `TRIAL_INACTIVE`; removal awaits approval (P2.28).
- Recommendation (P2.28 evidence: 7 slates, 47 games, best price only):
  1. Keep the 07:30 morning run and run the first `daily --with-odds` soon
     after it finishes (about 08:00 PT). Publish and bet SOG picks for
     sportsbooks and BetOnline from that run: the model's SOG side worsens
     about 0.2pp by mid-morning and 0.4pp by midday.
  2. Run a second capture at 11:00-12:30 PT and publish Points and Saves
     from it. Points lines are only about 77-83% posted before 10:00 and
     timing does not move Points prices; Saves lines barely exist before
     08:00 and cover 91-95% of games only from about 11:00.
  3. Prediction-market bets: take prices from a late pregame capture, about
     1-2 hours before the first puck (the existing FINAL_PREGAME band or
     earlier); they improve about 1pp from morning to late.
  4. Do not move the morning chain to 06:00: 06:00 gains about 0.16pp on the
     SOG side over 07:xx (3 slates) but has no picks, thinner Points and no
     Saves.
- Done when the operator decides; if a schedule changes, record the old and
  new times, the rollback (restore the prior plist and `launchctl bootstrap`),
  and update the capture contract.

### P2.27 Grade production SOG and Points from each game's latest pregame run

- Status: **FIXED AND RESTATED 2026-10-21** (operator-approved). New
  summary revisions for 10-10, 10-12, 10-15, 10-16, 10-17, 10-19 and 10-20
  were written through `postgame_learning.ensure_prior_learning` on the
  existing sealed packages; earlier summaries and packages are unchanged.
- Defect: the performance summary graded production SOG from one daily run
  (the latest READY run) and Points HGB from one capture (the latest). When
  the last run of the day came after some games started, those games were
  dropped even though an earlier run had predicted them pregame. On
  2026-10-20 the 11:58 PT run predicted all 11 games, but the 16:08 PT run
  covered only 6, so the summary graded SOG 497-151 and Points HGB 563-85 on 6
  games.
- Fix: both grades now go through the existing resilient selector
  (`select_latest_atomic_sources`, added 2026-10-18 for the resilient lanes)
  instead of a single source. A first version (d90a3b52) wrote its own
  per-game selection without reusing it; the rework replaces that. The two
  grading functions had used a single source since they were added on
  2026-10-09; nothing earlier was overwritten. Read-only replays: 2026-10-20
  SOG 911-271 and Points HGB 1,013-169 on all 11 games. Days that change:
  SOG 10-10, 10-12, 10-15, 10-17, 10-19, 10-20 (10-16 changes source only);
  Points 10-10, 10-12, 10-15, 10-16, 10-17, 10-19, 10-20. Tests:
  `backend/tests/test_nhl_production_sog_per_game_source.py`,
  `backend/tests/test_nhl_points_hgb_per_game_source.py`,
  `backend/nhl/tests/test_daily_receipt_source_proofs.py`.
- Restated records (before → after): SOG 10-10 843-228 → 1,182-318;
  10-12 157-56 → 238-83; 10-15 167-49 → 927-258; 10-16 unchanged 181-32;
  10-17 341-91 → 1,092-309; 10-19 172-44 → 338-91; 10-20 497-151 → 911-271.
  Points HGB 10-10 934-137 → 1,131-156; 10-12 186-27 → 271-50; 10-15 none →
  1,012-173 (grade record; no Phoenix side-by-side because one capture has
  no Phoenix control); 10-16 89-16 → 184-29; 10-17 376-56 → 1,216-185; 10-19
  182-34 → 360-69; 10-20 563-85 → 1,013-169.

### P2.29 Recheck plus-money-against-model picks before excluding them

- Status: **OBSERVING — recheck later** (operator decision 2026-10-24: not yet
  excluded from the 8rain uploads). Question: do picks where our fair price is
  minus money but the book's price on our side is plus money (market favors
  the other side) keep underperforming? This is the provisional Stage 3
  "opposite-side" region from `analyze_nhl_points_consideration_funnel.py`
  (HGB Points 0.5, 10-10 to 10-14: 77-115).
- Evidence 2026-10-24, from the `full_window_2026-10-24_both_sides` export
  (`--price-both-sides`): the last pregame prediction per player, line and day
  with model P(selected) > 50%; market = median across books of the same-book
  no-vig P(selected) and the median selected-side price. Graded from
  `outcome_value` against the line (the export's `outcome_side` was wrong for
  SOG and saves until P2.30).
  - New data, 10-15 to 10-23: plus money on our side 98-144 (40.5%; model
    expected 55.5%, market 41.7%) vs market agreeing 2,608-999 (72.3%). Market
    leaning the other way with our side still minus money: 106-108 (49.5%).
  - By market since 10-14: Points HGB 25-47 (34.7%), SOG 72-97 (42.6%), Saves
    too few. Through 10-14: Points 62-91, SOG 147-186.
  - A wider model-market gap does not help: Points plus-money picks with a
    20pp+ gap went 36-71 (33.6%). Possible exception, small: SOG 1.5 Under
    78-62.
  - The 8rain filter (fair -500 to -133, edge 10%) admits these picks, since a
    plus-money price creates a large apparent edge.
- Done when a later recheck on new slates either confirms the pattern (then
  propose an upload exclusion for the operator) or shows it fading. Rerun the
  export with `--price-both-sides` and repeat the same method.
- Cause study 2026-10-28 (Points HGB production, two-sided lines, export
  `--price-both-sides` through 10-27; market = median same-book no-vig;
  cohort = model P(selected) > 50% while the market prices our side below
  50%): 160-221 (42.0%) on 381 picks; since 10-16 (clean attempts inputs)
  74-99 (42.8%) on 173. What the model sees:
  - 10-10..10-15 (V1): broken inputs. Attempts below shots on goal on ~100%
    of rows and team shots too low; the model scored 0.40 points per
    player-game vs 0.46 actual. Fixed from 10-16 (P2.31); the 10-24 refit
    brought the overall mean to 0.45 vs 0.46 (market 0.57 vs 0.57 on
    two-sided player-games).
  - Position is not a model input. Since 10-16 on two-sided player-games:
    defensemen model 0.50 vs actual 0.47 (market 0.47); forwards 0.58 vs 0.63
    (market 0.62). Over picks the market opposes are 57% defensemen (17% of
    agreed Overs): big-minute, PP defensemen look like top forwards.
  - Points without shots are underrated: forwards in the top third of season
    points per shot on goal score 0.75, model 0.66, market 0.71; the lowest
    third (shooters) 0.49 / 0.49 / 0.53. Under picks the market opposes have
    lower team shot share (0.063 vs 0.095) and SOG rate at similar points.
  - Ceiling: since the refit the highest expected points on any player is
    1.49; players at 2.0+ points per game get about 1.28 (McDavid 10-28:
    34 points in 12 games, model 1.14, so Under 1.5 looked like a favorite).
  - Missed games deflate `last10_team_sog_share`: it divides the player's
    SOG over his last <=10 games by the team's SOG over the team's last <=10
    games, so a returning player's share is cut (Nugent-Hopkins 10-28: 3
    games, share 0.042 vs about 0.13 per game played). About 9% of two-sided
    player-games since 10-16; there the model says 0.36, market 0.47, actual
    0.39 (n=132), so the market overshoots too. A missing attempts rate is
    scored as 0 (`fillna(0)` in the scorer; 0.7% of rows).
  - 10-28 examples (not stars; slate points-per-game ranks 13, 23, 29 of
    206): Kyrou Under 0.5 (low 14.0 TOI and 0.055 shot share at 0.8 ppg),
    Nugent-Hopkins Under 0.5 (deflated share and missing attempts),
    Zegras Over 0.5 (high 0.112 shot share).
  - Scratch rows and scripts: `tmp/gap_study/` (git-ignored).
  - Breakdown 2026-10-28 (Points HGB, two-sided, since 10-16, 173 picks,
    74-99): by input cause, every group wins 43-50% (defenseman 61 picks,
    27-34; missed games 20; few games 14; scores without shots 22; star
    ceiling only 4, 2-2); 84 picks have no input cause (37-47). By gap:
    model up to 10 points above the market 45-43 (51%); more than 10 points
    29-56 (34%), below the market's own ~42%. Reading: the cohort selects
    the model's largest disagreements with a better-informed market, so
    input fixes shrink it but do not make it win; the ceiling fix (P2.39)
    touches 4 of 173.
  - All picks by model-minus-market gap (two-sided, since 10-16;
    2026-10-28): within 10 points model and market forecast alike (log loss
    Points 0.4742 vs 0.4730, SOG 0.6063 vs 0.6031; 88% of Points and 72% of
    SOG picks). Beyond 10 points the markets split: Points the market is far
    better (0.719 vs 0.632; model 10-15 above 110-85, 15+ above 45-44);
    SOG the model is better (0.578 vs 0.591; 15+ above 150-58 vs market
    55.5%), driven by Unders (1.5 U 76-32, 2.5 U 82-18, 3.5 U 31-8, each
    near the model's own rate), every date above the market; SOG Overs with
    big gaps did not (2.5 O 16-24). About 10 dates; SOG production was the
    formula until 10-25 and HGB after.
  - SOG over-15 Unders checked 2026-10-28 (export rows, 10-10..10-27, 95%
    ranges over dates): 214-87 (71%; range 65-82%) vs market 56%, model 78%;
    log-loss model minus market -0.023 (range -0.130 to +0.043, includes
    zero). Almost all formula-era: formula 206-82 on 13 dates (about 22 a
    day); HGB since 10-25 only 13 picks in 3 dates (8-5), so HGB rarely
    disagrees with the market this much. The results beat the market's price
    but the model was overconfident. The formula still runs as a shadow
    (`sog_poisson_formula_shadow`), so the band can be followed there.

- Live source defect found during the refit: since 2026-01 the database
  stores "no PP time" as NULL. Reconciliation staging inserts
  `pp_toi_minutes = NULL` (`postgame_reconcile/staging_sync.py`) and
  `fill_pp_toi_minutes_for_date.py` fills only positive PP overlaps, so zero
  is never written (2023-24: about 10-12k zeros per season; 2026: none; 1,622
  NULLs, mostly low-TOI skaters). Live `mean_pp_toi_last10` therefore
  averages only PP games (inflated) and is NULL, then 0, for non-PP players.
  Fixing the source (write verified zero when the game's PP reconstruction
  completed) is a production source change and needs operator approval.
- Source-fix scope (read-only, 2026-10-24,
  `backend/nhl/sql/repairs/verify_nhl_pp_toi_2026_null_scope.sql`): of the
  NULL PP rows since 2026-01-01, 7,414 are verified-zero candidates (shift
  charts complete within 1 minute of TOI, manpower segments present, zero
  overlap with own-team PP windows); 2,101 on 12 dates 2026-01-09..01-25 have
  positive overlap the existing fixer never filled; 1,949 lack shift charts
  (59 games), 107 lack segments (3 games), 4 lack TOI or match it badly. The
  official boxscore no longer carries per-player PP time, so shift overlap is
  the only source. The SOG PP-role features read `NULLIF(pp_toi_minutes, 0)`
  and are unaffected by zeros.
- Source fix prepared 2026-10-24, **not applied** (operator-approved to build,
  commit and stop before any write): migration
  `backend/nhl/sql/migrations/20261024_pp_toi_verified_zero_fill.sql` (+
  rollback and runbook), guarded call in `fill_pp_toi_minutes_for_date.py`
  (no-op until the function exists), receipt fields `verified_zero_fills` and
  `zero_fill_function_available`, tests
  `backend/nhl/tests/test_pp_toi_verified_zero_fill.py` and SQL fixture
  `backend/nhl/sql/tests/nhl_pp_toi_zero_fill_fixture_test.sql` (not run: no
  local PostgreSQL). Backfill preview receipt: 9,472 of 11,575 NULL rows would
  fill (7,371 zero, 2,101 positive) across 91 dates; 2,103 stay NULL.
- **Applied 2026-10-24.** The operator applied the migration as `postgres`
  through `operator_sql_editor_pp_toi_verified_zero_fill.sql` (receipt:
  installed, daily execute, no anon execute, SECURITY DEFINER); the SQL
  fixture was not run (no disposable PostgreSQL available). Read-only verify:
  all seven checks pass. The pre-commit preview matched the morning preview
  (rows SHA-256 `6332d783…`). Committed backfill through the governed fixer
  as the ingestion login, 91 dates: all 9,472 rows filled (2,101 positive,
  7,371 verified zero); the preview now returns no rows. 90 dates exited 0.
  2026-01-25 exited 2 on its invariant after its fills committed: game
  2025020822 (VAN-PIT), untouched by the backfill, has populated 0.00 PP for
  every VAN skater despite a 123-second VAN PP window (values ingested
  2026-01-26) — a pre-existing source error left for source review.
  Remaining NULLs: 2,101 in season 2025 (no shift charts 1,949; no segments
  107; PP SOG or multi-team guards 43; TOI mismatch 2) and 2 in season 2026.
  Receipts: `artifacts/analysis/nhl/pp_toi_2026_backfill_preview/2026-10-24_pre_commit/`
  (`backfill_commit_receipts.csv` SHA-256 `ad3283d6…`, console log
  `d010d642…`); data rollback `rollback_nhl_pp_toi_2026_backfill.sql`
  (SHA-256 `446aad3d…`). Daily runs now write verified zeros for new slates.
- **Team-swap correction applied 2026-10-24 19:10 UTC** by the operator as
  `postgres` through `operator_sql_editor_pp_toi_team_swap_2025.sql`
  (receipt: original 0, corrected 119, missing 0, other 0). Read-only verify
  as the research login matches; the correction role was revoked from
  `postgres`. The 2026-01-25 invariant now passes (VAN 10.27 PP minutes, PIT
  0), as do the other corrected dates. The season-2025 audit now shows only
  the four uncorrectable games (2025020386, 2025020559, 2025020565,
  2025020841).
- **Round 2 applied 2026-10-24 19:23 UTC** by the operator as `postgres`
  (before: original 88, corrected 0; receipt: original 0, corrected 88,
  missing 0, other 0). Read-only verify as the research login matches; the
  correction role is revoked; the season-2025 audit now shows only
  2025020386 (PP time without a window, no shift data).
- **Round 3 applied 2026-10-24 19:29 UTC** by the operator as `postgres`
  (before: original 36; receipt: original 0, corrected 36, missing 0, other
  0). Read-only verify matches; the correction role is revoked. The PP
  team-swap audit is now clean for every season (0 team-games with PP time
  but no window, 0 with a window but no PP time); all 243 rows across nine
  games corrected. Remaining P2.31 work: swapped `pp_sog` in these games, the
  season-2025 shift-chart storage defects, and a decision on an HGB shadow
  candidate.
- **HGB Points baseline switched 2026-10-24** (operator decision: a source
  correction, not a challenger, so no shadow period). Production now scores
  with the R1 refit (frozen V1 recipe, fill-zero), frozen under
  `artifacts/analysis/nhl/points_hgb_pp_corrected_refit/production_2026-10-24/`
  and force-added to git as V1's artifact was: artifact SHA-256 `94e75216…`,
  model identity `fb701c67…` (supersedes `a53f43d5…`). Reproducibility: two
  fresh refits from the saved training matrix match each other and the frozen
  artifact exactly on the 47,023-row holdout (the matrix must be read with
  `float_precision="round_trip"`; pandas' default parser shifts last digits
  enough to move tree bin edges). Evidence: 2025 holdout Brier 0.2058 vs V1
  0.2068; 2026 settled 0.5 lines 0.2060 vs V1-as-captured 0.2134. Parity on
  the 2026-10-24 slate (607 players): mean P(over 0.5) 0.331 to 0.315, 27
  side flips (18 over-to-under), 0 invalid predictions; with features rebuilt
  from the corrected database, 28 flips and mean 0.329 to 0.306, mostly lower
  over-probabilities for low-PP players. Smoke test through
  `capture_from_files` on the day's retained inputs: deterministic replay
  pass, 0 crossings, new identity stamped. `points_hgb_promotion` gate J and
  the integration verifier now read the scorer's production artifact instead
  of a hard-coded V1 path. The integration verifier's synthetic fixture,
  which predated the exporter's input schema (no official SOG, outcome
  timestamps or home/away binding) and failed before scoring, was updated
  2026-10-24; `build_evidence()` now runs it without writing, and the stored
  evidence was refreshed (PASS, deterministic replay, 0 crossings, artifact
  `94e75216…`, identity `fb701c67…`, helper/CLI/exporter/scorer checksums
  current), so gate J passes on the evidence itself. Test:
  `test_verify_points_hgb_routine_daily_integration.py`.
- **HGB grade after the mid-day switch, fixed 2026-10-25.** The 10-24
  performance summary showed Points 599-691: that headline row is the Phoenix
  incumbent shadow (`points_phoenix_lr`), and the production HGB grade had
  failed non-blocking with `HGB_PLAYER_SELECTED_FROM_MULTIPLE_MODEL_IDENTITIES`.
  Cause: `_hgb_selector_candidates` keyed selection by the fitted identity, so
  V1 (12:01 run) and corrected (17:43, 21:09 runs) predictions of the same
  player-game counted as different predictions and both were selected. Fix:
  key by player-game under the fixed construction label (same as the daily
  receipt), record fitted identities per contributing capture and in
  `fitted_model_identities`; the summary now labels the Phoenix reference row
  as the incumbent shadow and says when the HGB grade is unavailable. Tests:
  two mid-day switch cases in `backend/tests/test_nhl_points_hgb_per_game_source.py`
  (the first reproduces the original error on the old code). 10-24 restated
  through `ensure_prior_learning` (package reused, no provider calls): new
  summary `performance_summary=3ad23839…`; HGB production 1,099-191 (85.2%)
  on 430 players (0.5 285-145, 1.5 389-41, 2.5 425-5); sources 12:01 V1 run 2
  games / 100 player-games, 17:43 corrected 8 / 407, 21:09 corrected 2 / 104;
  Phoenix same-capture 610-680.
- Strength-split SOG audit (read-only, 2026-10-24): the swapped `pp_sog` is
  not limited to the nine games. Per-skater SOG by strength rebuilt from the
  retained official play-by-play (situation code from the shooter's side;
  total SOG reproduced on 1,426/1,428 control rows) shows stored `pp_sog` and
  `sh_sog` reversed: season 2025, 352 games with retained PBP, 12,672 rows,
  11,981 exact pp/sh flips, 0 games matching, 691 rows also differing on even
  strength; stored totals 654 PP / 3,455 SH vs official 2,866 / 522. Seasons
  2023-24 have the same lopsided totals (3,061/3,966 and 7,016/8,843 across
  about 85k rows) but no retained PBP to confirm. Season 2026 never writes
  these columns. Readers: only the zero-fill guard `COALESCE(pp_sog,0)=0`
  (conservative under the flip; season 2026 unaffected); the HGB and SOG
  PP-role features do not read them. `pp_sog` is an ordinary ingest-updatable
  column, not a protected one.
- **Season-2025 strength-SOG correction applied 2026-10-24 19:43 UTC**
  (operator-approved) as the ingestion login (`proppadia_nhl_daily_login`)
  in one transaction: 2,860 rows updated, committed only at the exact count
  (receipt `artifacts/analysis/nhl/strength_sog_correction_2026-10-24/apply_receipt.json`).
  Read-only verify: original 0, corrected 2,860, missing 0, other 0. Season
  2025 stored totals are now 2,861 PP / 573 SH / 16,296 EV shots (were 656 /
  3,476).
- **Seasons 2023-24 correction applied 2026-10-24 20:53 UTC**
  (operator-approved) as the ingestion login, one transaction per season,
  committed only at the exact count: 2023 11,845 rows, 2024 13,950 rows
  (receipt `.../strength_sog_correction_2026-10-24/apply_receipt_2023_2024.json`).
  Read-only verify: 2023 corrected 11,845, 2024 corrected 13,950, original,
  missing and other 0. Stored totals now 2023 11,225 PP / 2,053 SH, 2024
  9,174 / 1,775, 2025 2,861 / 573. The strength-split SOG item is closed;
  rows left alone: 36 (2025) and 87 (2023-24) whose stored total SOG
  disagrees with the play-by-play.
- Seasons 2023-24 correction prepared 2026-10-24 (history)
  (operator-approved download): official play-by-play for all 2,542 games
  with a stored split (2,502 requests to api-web.nhle.com plus the 40-game
  sample, 0 failures, 323 MB, manifest with per-file SHA-256 under
  `artifacts/analysis/nhl/strength_sog_correction_2026-10-24/pbp_2023_2024/`).
  To correct: 2023 11,845 rows (stored 3,031 PP / 3,953 SH vs official
  11,195 / 2,040), 2024 13,950 rows (6,961 / 8,811 vs 9,119 / 1,743); 87 rows
  with a stored-total mismatch left alone; 59k rows already correct. Proposal
  SHA-256 `0118f7ea…`. The per-season SQL is large generated output, kept in
  the evidence folder (`{repair,rollback,verify}_nhl_strength_sog_{2023,2024}.sql`,
  checksums in `sql_2023_2024_manifest.json`) and regenerated by
  `backend/nhl/scripts/build_nhl_strength_sog_correction_sql.py`; tests
  `test_build_nhl_strength_sog_correction_sql.py` run both real files on the
  rollback-only test database. Verify before: 2023 original 11,845, 2024
  original 13,950.
- Season-2025 strength-SOG correction prepared 2026-10-24 (history):
  2,860 rows in 352 games where the stored (ev, pp, sh) split differs from the
  official play-by-play; 9,776 rows already match; 36 rows whose stored total
  SOG disagrees with the play-by-play are left alone. 171 corrected rows were
  internally inconsistent (stored split did not sum to stored SOG); every
  corrected split sums to the row's total. Files
  `backend/nhl/sql/repairs/{repair,rollback,verify}_nhl_strength_sog_2025.sql`
  (run as the ingestion login, all-or-nothing guard), evidence
  `artifacts/analysis/nhl/strength_sog_correction_2026-10-24/`; tests
  `test_strength_sog_2025_correction_sql.py` pass on the rollback-only test
  database; verify before: original 2,860, corrected 0.
- Seasons 2023-24 sample (operator-approved, 40 official PBP requests, saved
  under `.../strength_sog_correction_2026-10-24/pbp_sample_2023_2024/`): not a
  clean pp/sh swap. 2023: 637 rows, stored 42 PP / 58 SH vs official 182 / 41,
  167 rows neither matching nor flipped; 2024: 683 rows, 105 / 158 vs 120 / 23,
  220 neither. A column swap would not fix these seasons; only per-game
  replacement from play-by-play (about 2,500 more requests) would.
- **Season-2025 shift-chart correction applied 2026-10-24 21:00 UTC**
  (operator-approved) as the ingestion login in one transaction: 208,283
  rows updated, committed only at the exact count (receipt
  `artifacts/analysis/nhl/shiftchart_2025_correction_2026-10-24/apply_receipt.json`).
  Read-only verify: still_fixable 0, whole-game seconds 0, null seconds 0,
  null team 0, other conflicts 0; no season-2025 game has whole-game
  seconds, missing shift seconds or missing team IDs. The shift-chart item
  is closed; the teams 28/54 rows under 2025020565 remain as the official
  payload filed them.
- Season-2025 shift-chart correction prepared 2026-10-24 (history):
  every defect is recoverable from the official payload stored on the same
  row (`raw_json`: period-relative startTime/endTime/duration, teamId; payload
  gameId equals game_id on all 783,643 rows; 0 conflicting values). 208,283
  rows in 383 games: 130,918 whole-game-second times, 77,098 missing times,
  76,438 missing durations, 13,915 missing team IDs. Compact payload-driven
  UPDATE run as the ingestion login (which already holds UPDATE on
  `nhl.shiftcharts_raw`), guarded by the exact count:
  `backend/nhl/sql/repairs/repair_nhl_shiftcharts_2025_from_payload.sql`
  (`:expected_rows` = 208283) and `verify_nhl_shiftcharts_2025_from_payload.sql`
  (before: still_fixable 208,283, other_conflicts 0). Rollback generated from
  the preview snapshot by `backend/nhl/scripts/build_nhl_shiftcharts_rollback_sql.py`
  (11 MB, SHA-256 `376fe8dd…`, in
  `artifacts/analysis/nhl/shiftchart_2025_correction_2026-10-24/` with the
  snapshot, SHA-256 `56dfe23e…`). Tests
  `test_shiftcharts_2025_payload_correction_sql.py` pass on the rollback-only
  test database. Not changed: the teams 28/54 rows filed under 2025020565 (the
  official payload itself carries gameId 2025020565; ingest cannot delete).
  Already-populated PP values are unaffected (the fixer only fills NULLs).
- Round 3 prepared 2026-10-24 (history; operator-approved fetch):
  one official shiftcharts request for 2025020386 (792 rows, SHA-256
  `c26b9a08…`, saved under `.../pp_toi_team_swap_correction_2026-10-24/round3/`,
  no database write). Both penalties were on team 10, so team 15 had the
  power play (281 s of official situation codes, matching the stored
  segments); all 36 skaters complete; reconstruction 23.42 skater-minutes.
  36 rows to correct (proposal SHA-256 `1abb26a5…`); files
  `backend/nhl/sql/repairs/*_pp_toi_team_swap_2025_round3.sql`; tests pass on
  the rollback-only test database; verify before: original 36, corrected 0.
  The shift chart itself is not loaded into `nhl.shiftcharts_raw`.
- Round 2 prepared 2026-10-24 (history): 88 rows in 2025020559,
  2025020565 and 2025020841, rebuilt from each shift row's official payload
  (`shiftcharts_raw.raw_json`: gameId, teamId, period-relative times,
  typeCode 517) because the derived columns are unusable there; all 36
  skaters complete per game, reconstruction 12.19/10.35/33.17 skater-minutes
  for 146/124/398-second windows. Files
  `backend/nhl/sql/repairs/*_pp_toi_team_swap_2025_round2.sql` (repair,
  rollback, verify, SQL-editor block), proposal SHA-256 `85736bf6…`, evidence
  `.../pp_toi_team_swap_correction_2026-10-24/round2/`; tests
  `test_pp_toi_team_swap_round2_correction_sql.py` pass on the rollback-only
  test database; verify before: original 88, corrected 0. 2025020386 has no
  shift data at all and needs an official shift-chart download.
- Season-2025 shift-chart integrity (read-only audit, 1,036 games): 260 games
  store `start_sec`/`end_sec` as whole-game seconds instead of
  period-relative; 102 have NULL seconds; 74 have NULL `team_id` rows;
  2025020565 also holds another game's shifts (teams 28 and 54). Season 2026
  is clean. None of the 683 games in today's backfill had whole-game seconds
  or mixed games, and no zero-filled player had team-less shift rows, so
  today's fills are unaffected. Any future shift-based work on season 2025
  must read the payload or repair these columns first. Open: the swapped
  `pp_sog` values and the 2025020386 download.
- Team-swap correction prepared 2026-10-24 (history). The VAN
  2025020822 zeros belong to a class: read-only audit of season 2025 found
  team-games whose PP time sits on the team with no power play. Retained
  official play-by-play (penalty records and situation codes, rebuilt with
  `backfill_game_manpower_segments`; identical to the stored segments)
  confirms the stored values are on the wrong team. Five games pass every
  check (complete shifts for all skaters, reconstruction within 4.5-5.5x
  five skaters times the window): 2025020493, 2025020605, 2025020619,
  2025020822, 2025020831; 119 rows to correct (proposal SHA-256
  `62d44116…`, evidence `artifacts/analysis/nhl/pp_toi_team_swap_correction_2026-10-24/`).
  Prepared: `backend/nhl/sql/repairs/repair_nhl_pp_toi_team_swap_2025.sql`,
  rollback, read-only verify (2026-10-24: original 119, corrected 0) and the
  SQL-editor block `operator_sql_editor_pp_toi_team_swap_2025.sql` (grants
  and revokes the correction role in one transaction). Tests
  `backend/nhl/tests/test_pp_toi_team_swap_correction_sql.py` pass, including
  the real repair/rollback/guard/editor run on the rollback-only test
  database. Not correctable yet: 2025020386 and 2025020559 (no shift charts),
  2025020565 (reconstruction implausible), 2025020841 (one skater's shifts
  incomplete). The stored `pp_sog` in these games appears swapped the same
  way (follow-up; not read by the HGB or SOG PP-role features).
- HGB research refit rerun on the corrected database (2026-10-24,
  `.../points_hgb_pp_corrected_refit/2026-10-24_post_backfill/`): the research
  NULL-as-zero rule now touches 14 rows (was 6,033); results unchanged (2025
  holdout R2 Brier 0.2056; 2026 market subset R2 0.2311 vs market 0.2249).
  The live source fix reproduces the research rule. Before a shadow
  candidate: apply the team-swap correction and decide on a shadow run.
- Research refit (`backend/nhl/scripts/run_nhl_points_hgb_pp_corrected_refit.py`,
  output `artifacts/analysis/nhl/points_hgb_pp_corrected_refit/2026-10-24/`,
  git-ignored): read-only pull as the research login; features rebuilt with
  the live `build_features`; labels from the restored official outcome frame
  (database log goals/assists are empty) and 2026 reconciliation outcomes;
  2023-24 legacy team IDs bound to the canonical side through `is_home`
  (85,440 rows; agrees with the 2026-10-15 reconstruction on 90,246/90,246);
  2023-24 start times are missing, so a 23:00 UTC placeholder (features use
  game date only); NULL PP read as 0 when the skater played, had no PP SOG and
  the team-game has PP time (6,033 rows, 2025-26 only); 17 unknown SOG read as
  0; 216 2025 targets dropped (games with no database logs). Unchanged features
  reproduce the frozen matrix on about 99% of rows. Candidates: R1 (frozen
  recipe, fill-zero) and R2 (NaN-native), both reproducible.
- Results. 2025 holdout (47,023): V1 Brier/log loss 0.2068/0.6017; R1
  0.2064/0.6007; R2 0.2062/0.6003. 2026 retrospective, all settled 0.5
  (3,399): V1 as captured 0.2134/0.6163; V1 on corrected features
  0.2086/0.6055; R1 0.2060/0.5997; R2 0.2057/0.5990. With a two-sided market
  (1,709): market 0.2249, R2 0.2311, V1 captured 0.2392; selected-side records
  market 1,093-616, R2 1,054-655, V1 1,045-664. P2.29 cohort (312, market
  disagrees with V1): V1 129-183, R2 151-161, market 183-129. By PP time the
  refit fixes most of the 3+ minute under-prediction (4+ min: actual over 59%,
  V1 48%, R2 57%, market 59%).
- Reading: correcting PP inputs and refitting closes about half of V1's gap to
  the market and most of the P2.29 damage, but the market still leads. The
  2026 rows use today's database values, which may include later source
  corrections, so they are retrospective. Before any promotion: fix the live
  NULL-PP source, run a candidate prospectively in shadow, and apply the
  existing promotion gate.

### P2.51 Saves station search: readiness for the operator's request

- Status: **READY, NOT ADOPTED** (operator 2026-11-12: "adding saves to the
  search is nearing and we should be ready for when I ask"). Nothing changes
  until the operator asks; no calibration without approval.
- Evidence (`tmp/saves_band_grade.py`, production
  `NHL_SAVES_SHOTS_X_SAVE_RATE_V1`, slates 11-02..11-11; 11-01 had no saves
  prices at the operator's books; upload nearest 14:34 ET, best price at
  BetOnline/Novig/Pinnacle from the latest odds at or before it; actual
  starters only). 672 starter-lines, 264 two-sided.
  - Model leans Under: on 132 two-sided lines the Over hit 45.5%, market
    no-vig 47.8%, model 41.1%. Overs almost never show edge at these books.
  - Under, fair 57-75% (-133 to -300), edge 4+: 42-26 (62%) vs breakeven
    54%, +$95 at $10 (68 plays, 55 starts, 10 slates). Edge 2-4: 1-5. Edge
    6+: 26-17. Fair 50-57%: about even.
- Proposed starting search: Saves Under, fair -300 to -133, edge 4+, no cap;
  no Saves Over search yet. Confirmed starters only: the model scores every
  goalie, and books void a goalie who does not start; lines post from about
  08:00 PT and cover 91-95% of games from about 11:00 PT (P2.28).
- Gaps: Kalshi lists NHL saves markets (7 on 2026-11-12) but no Kalshi saves
  quote has reached our feed in 37 slates (Kalshi arrives as Points, h2h and
  totals only); Bookmaker is not in the feed. Several lines per goalie are
  correlated, so 68 plays is closer to 55 independent starts.

### P2.50 Points attachment ignored alternate lines, so Kalshi never attached

- Status: **DONE 2026-11-12** (operator: "Yes, include them").
  `build_points_with_market.py` read only `player_points`; Kalshi posts Points
  only as `player_points_alternate`, so Kalshi-only lines counted as
  unmatched in the Points market attachment and the daily summary's
  market-coverage count. The two-sided W/L level, input watch and
  all-candidate evaluation already read alternates (11-11: 486 Kalshi Points
  quotes), so no W/L record changed.
- Fix: the attachment reads both keys; a book's standard quote wins at the
  same line and side. Test
  `test_alternate_points_quotes_attach_and_standard_wins_within_a_book`
  replaces the 10-07 test that kept alternates out (written when alternates
  were first captured; no stated reason beyond keeping them distinct).
- Check on the 11-11 19:33Z odds: priced player-lines at 0.5/1.5/2.5 went
  from 317 to 412, two-sided from 255 to 330, 270 now include Kalshi; the
  0.5 median Over price moved 0.41 implied points on average.
- Not changed: the 8rain upload row set (predictions spine, left join) and
  Saves alternates.
- Found while verifying, not fixed (outside this change; same failures with
  and without it): 6 tests fail in `backend/tests` --
  `test_nhl_points_hgb_per_game_source.py` (2, `HGB_FROZEN_CONTRACT_MISMATCH`,
  fixtures predate the 11-01 goals+assists cutover) and
  `test_nhl_prediction_only_entry_points_v1.py` (4,
  `SAVES_REFIT_HISTORY_DSN_MISSING`). `backend/nhl/tests` passes.

### P2.50 Weekly evaluation pooled retired models with current ones

- Status: **FIXED 2026-11-15** (operator: "Yes, fix the report", after asking
  whether the report's gaps are understood and tested).
- Defect: every season table but W-L counted production rows from
  `SOG_START`/`POINTS_START`, so SOG mixed the Poisson formula (10-08..10-24)
  with HGB, and Points mixed three retired models (10-10..10-31) with the
  current goals + assists model (`8cda6061…`, from 11-01). The improvement log
  (IMP-001..033) was built from those pooled rows; most entries were flagged
  on formula-era SOG.
- Fix: `build_nhl_weekly_model_evaluation.py` keeps each lane's current
  production model only, reusing the price view's `lane_days` (SOG HGB from
  10-25; Points by current model identity). Retired Points rows stay in the
  gap table as `points retired models`; the formula lane is unchanged. Log
  keys now start with the model (`NHL_SOG_COUNT_HGB_V1|…`,
  `NHL_POINTS_HGB_8cda6061|…`); IMP-001..033 set to RETIRED_MODEL (history
  kept, `retired_note`), a hand-set status the weekly run never changes.
- Rebuilt 11-14 report, current models only. Two-sided gap table: SOG model
  15+ above on Overs 62-20, log loss 0.480 vs market 0.596; Points Under
  model 10-15 above 92-59, market better (0.663 vs 0.612). New log entries:
  IMP-034/035 SOG Over 1.5 at .50-.55 (45.3% vs 52.5%, n=333; two-sided
  43.3%, n=270), IMP-036 SOG Over 2.5 .50-.55 two-sided, IMP-037 Points
  Under 0.5 .45-.50 two-sided, IMP-038 SOG Over 2.5 .60-.70 two-sided
  (underconfident).
- Open: no entry has a hypothesis or test (none TESTING). First candidate:
  IMP-034/035, the largest current gap. Outside the operator's 8rain filters
  (Fair Odds −133 or shorter = model 57%+).
- **Test plan, IMP-034/035 SOG Over 1.5 at P(over) .50-.55** (operator
  "Yes, plan the test", 2026-11-15). Findings so far (read-only, scratch
  `tmp/gap_split/`):
  - Live 10-25..11-14, outcome buckets rebuilt from each player-game's
    1.5/2.5/3.5 grades: the whole 1.5-1.9 expected-shots range is low on 2+
    shots (.45-.50 43.5% vs 47.5%, n=375; .50-.55 45.3% vs 52.5%, n=333;
    .55-.60 53.6% vs 57.7%, n=291); 3+ shots in the same range is on target
    (.50-.55 24.3% vs 25.9%); bands below .45 and above .60 are within 2
    points. Weekly in the band: 37%, 55%, 42% (n about 100 each).
  - Market: two-sided priced 270 picks, market 51.6% vs model 52.5%, actual
    43.3%. The market missed the band too, so it is not information the
    market had and the model lacked.
  - Holdout: the research script's own pull and fit (fit before 2026-01-01,
    scored 2026-01..04, 1,437 rows in the band) give 51.6% vs 52.4%; count
    distribution matches Poisson within 2 points at every count; variance /
    mean 1.09-1.16 in every band; D 53.7%, F 50.7%. Not a flaw of the
    model's form; something in the 2026 live season.
  - Hypotheses: (1) noise, about 3 standard errors over the ~1,000 live rows
    at .45-.60; (2) wider game-to-game spread for mid-volume shooters in 2026;
    (3) league shot-rate drift (October shots per 60 5.96 / 5.71 / 5.54 for
    2024-2026, P2.33); (4) ice-time role changes that the 10-game inputs lag
    (P2.44 role-change watch).
  - Step 1, read-only diagnostic (week of 2026-11-16): join live HGB latest
    pregame picks to official SOG and the features rebuilt by
    `research_nhl_sog_hgb_count_model.build`; in the band compare with the
    holdout: actual mean vs expected (3), variance / mean and 0/1/2/3+ shares
    (2), last-5 vs last-10 TOI and PP TOI (4), position, games this season.
  - Step 2: recheck at the 11-22 weekly (band n about 450). If it holds and
    step 1 names a cause, propose one fix as a shadow under the promotion
    rules (4 weekly evaluations): an input fix (refit) for (3) or (4); a
    count-spread change for (2) is asked first, since it reshapes
    probabilities (no calibration without approval). If it fades or step 1
    shows nothing, keep it OPEN and watch.
  - Betting: outside the operator's 8rain SOG filters (Fair Odds −133 or
    shorter, model 57%+); no filter change.
  - **Step 1 result, 2026-11-15** (operator "Yes, run step 1"; read-only,
    research identity; `tmp/gap_split/step1.py`, `pp.py`). 5,218 live HGB
    Over 1.5 picks 10-25..11-14 joined to official SOG and the features rebuilt
    by `research_nhl_sog_hgb_count_model.build`; holdout as above. Mid band =
    P(over 1.5) .45-.60 (live 999 rows, holdout 4,584): 2+ shots 47.1% vs
    model 52.1% live, 51.2% vs 52.2% holdout.
    - (3) Level: live overall mean 1.530 actual vs 1.524 expected, on target;
      in the mid band 1.710 vs 1.752 (0.976), worth about 1-2 of the 5 points.
    - (2) Spread: mid-band variance/mean 1.19 live vs 1.13 holdout; the
      missing 2+ games went to 0 (+2.2 vs Poisson) and 1 (+2.8), 3+ on
      target (25.8% vs 25.7%). Partial at most.
    - (4) Role/TOI: not the cause. Picks whose game TOI was within 1 minute
      of their 10-game average missed most (43.3% vs 52.2%; holdout 51.0%);
      TOI-trend groups are all low.
    - **New, power-play time** (P2.45): mid band by last-10 PP TOI, live vs
      holdout 2+ shots minus model: 0.25-1.0 min 35.2% vs 50.7% (n=105;
      holdout -0.9), 1-2 min 44.7% vs 51.7% (380; -0.9), 2-3 min 46.8% vs
      52.4% (237; -1.4), 3+ min 57.9% vs 53.8% (235; -0.6). All picks: actual
      / expected 0.97-0.98 at 0.25-2 min, 1.04 at 3+ min. Mid-band PP TOI
      2.06 min live vs 1.71 holdout; PP share of TOI 8.4% vs 7.6%. The model
      reads 2026 PP minutes on the training seasons' scale, so second-unit
      players look more involved than they are and top-unit players less.
  - Conclusion: the leading cause is the 2026 PP TOI shift; level and spread
    are minor. Next: P2.45 (official PP opportunities and minutes vs stored
    values for sample games) decides the route: a sourcing/fill defect is a
    data fix with no model change; real extra power plays need a model input
    change (PP TOI relative to the season's league level, or a refit with
    2026 data) as a shadow under the promotion rules. PP TOI is also a Points
    input; check IMP-037 (Points Under 0.5 .45-.50) the same way. Weekly
    recheck 11-22 continues.
  - P2.45 checked 2026-11-15: real PP time is flat; the training seasons'
    stored PP TOI is corrupted (2025-10..12: top-unit players at 53-71% of
    official, non-PP players credited). Route there: scope, governed repair,
    official-source daily fill, SOG HGB refit as a shadow.

### P2.51 SOG HGB refit on corrected PP TOI (route B)

- Status: **V2 REPLACES V1 FROM THE 2026-11-15 SLATE (operator decision
  2026-11-15: "replace the v1 model with the corrected power play data.
  suggesting to keep a model with known bad data is unsupported no matter
  the results").** Recorded in `docs/nhl/model_promotion_rules.md` (operator
  decisions); the earlier "V1 stays" conclusion below is withdrawn. Follows P2.45 (90,531 PP TOI values corrected to the NHL stats
  API) and P2.50 (IMP-034/035: production SOG HGB `NHL_SOG_COUNT_HGB_V1`
  overrates light-PP shooters and underrates top-unit ones live).
- Route: B in `docs/nhl/model_promotion_rules.md` (source-data correction:
  same features, recipe and hyperparameters; no shadow period). Gates: holdout
  and retrospective scores no worse than production and better on the
  corrected feature's segments (PP bands); two refits identical; new model
  identity; one-step rollback; live parity on a current slate.
- Note: from the 2026-11-15 11:30 PT run, V1 already scores on corrected live
  PP inputs while its fit still reflects the old values; the weekly report
  and IMP-034/035 measure that mix until a cutover.
- Steps (read-only on the database; artifacts git-ignored):
  1. Training frame: rebuild with the freeze script's code from the corrected
     database (`freeze_nhl_sog_hgb_count_model.py` path, seasons 2024-2025,
     same eligibility). Compare with the retained V1 frame
     (`frozen_2026-10-25/training_frame_rebuilt.csv.gz`, SHA-256 in
     `shadow_contract.json`): rows, keys and which features changed (PP TOI
     only is expected; any other change stops the route-B claim).
  2. Holdout, like for like: fit the recipe on each frame before 2026-01-01
     (old vs corrected), score both on 2026-01..04 with corrected features
     (the live reality). Poisson log loss, Brier at 1.5/2.5/3.5, paired
     date-clustered intervals; by last-10 PP TOI band (0-0.25, 0.25-1, 1-2,
     2-3, 3+ min) and by line and side.
  3. Retrospective live, 2026-10-25..11-14: the full refit (V2, seasons
     2024-2025 corrected) vs V1 on the graded production player-games, both
     with strict-prior corrected features; the same measures plus the
     IMP-034 band (P(over 1.5) .45-.60) and the two-sided market comparison.
  4. If the gates hold: freeze V2 (`nhl_sog_count_hgb_v2.joblib`, own
     identity and contract, two identical refits), live parity on a slate,
     report side flips; then ask the operator for the cutover (V1 kept as
     rollback, formula stays the fallback and shadow).
  5. If not: record the result, keep V1, and reopen IMP-034/035 with the
     finding.
- Points: production `8cda6061` (fit on 2023-24 and 2024-25, both
  corrected) gets the same treatment as a separate item after this one;
  check IMP-037 then.
- **Results 2026-11-15** (`backend/nhl/scripts/research_nhl_sog_hgb_pp_corrected_refit.py`,
  read-only; output `artifacts/analysis/nhl/sog_hgb_count_model/pp_corrected_refit_2026-11-15/`,
  git-ignored, regenerate by rerunning).
  - Step 1: corrected frame 90,598 rows, same keys as V1's retained frame;
    only `pp_toi_avg_10` changed (89,646 rows). SOG and every other feature
    identical, so the route-B premise holds. Corrected frame SHA-256
    `7d4278ef0fdf8859173bbbd3c819d2e279a4a757bbda5edbee3cbd298575df01`.
  - Step 2, holdout 2026-01..04 (24,213 rows, both scored on corrected
    features): log loss old fit 1.52961, corrected fit 1.52965; paired
    corrected - old +0.00004 (95% -0.00059 to +0.00069). Brier 1.5 .2091 /
    .2091. By last-10 PP band (log loss old / corrected): 0-0.25 1.3084 /
    1.3079, 0.25-1 1.4826 / 1.4809, 1-2 1.5966 / 1.5976, 2-3 1.7343 /
    1.7356, 3+ 1.8522 / 1.8527. No difference.
  - Step 3, live 2026-10-25..11-14 (5,208 graded production player-games):
    log loss V1 as published 1.52320, V1 on corrected inputs 1.52254, V2
    1.52177; paired V2 - V1 corrected inputs -0.0008 (95% -0.0023 to
    +0.0012), V2 - V1 published -0.0014 (-0.0036 to +0.0007). IMP-034 band
    (own P(over 1.5) .45-.60): V1 published 47.2% vs 52.1% (999), V1
    corrected inputs 47.5% vs 52.2% (987), V2 46.8% vs 52.3% (1,024). By PP
    band V2 moves the 3+ group's mean from 2.376 to 2.395 (actual 2.472) and
    the 2-3 group away (1.918 vs 1.842). Line and side: no segment differs
    by more than 0.4 Brier points.
  - Conclusion: the PP TOI correction was right for the data, but this
    model barely uses PP TOI (shrunk shot rate dominates, P2.33), so the
    refit changes nothing measurable and does not close IMP-034/035.
    P2.50's PP-band attribution was a correlation in live rows, not the
    cause; the light-PP over / heavy-PP under pattern persists under V2.
    Route B requires better on the corrected feature's segments: not met.
    No cutover; V1 unchanged. IMP-034/035 stay OPEN with the 11-22 weekly
    recheck; candidate causes left: noise (about 3 standard errors) and a
    real 2026 shift in PP shot share that a 10-game PP TOI average does not
    carry.
- **Cutover 2026-11-15.** `freeze_nhl_sog_hgb_count_model.py --freeze-v2`
  wrote `frozen_2026-11-15/` (`nhl_sog_count_hgb_v2.joblib` SHA-256
  `197d6f1033b27ef994766d6fb1bebb365dc817d4bfa45800a36798834e6befe8`,
  contract with `supersedes` V1, training frame `7d4278ef…` = the frame
  evaluated above; two refits identical). `sog_hgb_count_model.py` selects by
  `NHL_SOG_HGB_VERSION` (default V2; V1 = rollback), each version pinned to
  its own artifact digest; `hgb_identity_for_slate` labels slates before
  2026-11-15 as V1 (8rain candidates, all-candidate export). The weekly
  evaluation, improvement-log key and plus-money view take the SOG window
  from the identity each daily summary records. Input-watch ranges
  regenerated from V2's frame (only `pp_toi_avg_10` changed: p99 3.841 to
  4.303). The default switched at 11:25 PT on 2026-11-15, before the 11:30
  run; all five games that day started at 16:30 PT or later, so every
  game's last pregame prediction is V2 (operator: "why not fully cut over to
  v2 today?"). Live parity on the 2026-11-15 08:30 run's
  features (198 model rows): 0 invalid, 0 ladder crossings, side flips 6 /
  0 / 0 at 1.5 / 2.5 / 3.5 (all near 50%), mean expected shots 1.422 to
  1.452. NHL suites pass with either version active (852).
- V1-keyed improvement-log entries (IMP-034/035/036/038) set to
  RETIRED_MODEL at the cutover; V2's segments start fresh from its graded
  slates (the 11-22 weekly will have 11-15..11-21 only).

### P2.52 SOG modeling review: what a better structure would use

- Status: **OPEN 2026-11-15** (operator: "is using a shrunk rate the best we
  can do? seems we are not approaching sog with enough diligence if such a
  huge data defect that should change predictions in fact doesn't
  contribute anything"). Research only until the operator approves a step.
- Why the PP correction moved little (P2.51): every production input is a
  version of the player's all-situation shot rate times ice time (5/10/20/
  season/prior-season SOG per 60, the shrunk rate and its lambda, TOI, shot
  attempts per 60). PP shots already sit inside those rates, so a separate PP
  minutes column adds little once the rate is known; the trees put almost
  all weight on the shrunk lambda. The model cannot use PP time the way it
  works on ice: a player's PP minutes matter through his PP shot rate and how
  many power plays his team will get tonight, and neither is an input.
- Candidate structure, each to test out of sample on corrected data against
  V2 (paired log loss and Brier by line and side, date-clustered intervals):
  1. Situation split: expected shots = EV SOG per 60 x expected EV minutes +
     PP SOG per 60 x expected PP minutes (+ SH). The raw logs carry `ev_sog`,
     `pp_sog`, `sh_sog`; the stats API also gives `evTimeOnIce` and
     `shTimeOnIce` per player-game (not stored yet).
  2. Tonight's PP minutes: the player's PP share of team PP time times the
     team's expected PP time from both teams' penalty-drawn and penalty-taken
     rates (official team PP opportunities per game).
  3. Deployment: projected lineups (P2.47 trial: line and PP unit) and the
     role-change watch (P2.44) as inputs once their timing is reliable.
  4. Game script: market win probability and total (trailing teams shoot
     more; P2.46 matchup work).
  5. Shot quality to SOG: attempts and the player's on-target rate.
  6. Count shape: negative binomial where the spread is wider than Poisson
     (variance / mean 1.1-1.2 overall, more for some players), mostly for
     2.5 and 3.5.
- First step proposed: an ablation on the 2026-01..04 holdout and the
  2026 live window: V2 vs V2 + situation split (1) vs + tonight's PP
  minutes (2), read-only, with the IMP-034 band and PP bands reported.
- Question under evaluation (operator 2026-11-15, asked, not decided): would
  a component structure serve better than one all-in-one model ("if using a
  one solution that covers all you may never find another one solution that
  is better and growth is stopped")? Approach: pursue improvement over time,
  letting the data decide at each step; production changes only when the
  evidence supports it. Candidate structure:
  expected shots = sum over situations (EV, PP, SH) of
  [expected minutes in that situation] x [shot rate in that situation],
  then game adjustments (opponent, script), then a count distribution for
  the line probabilities. Each component is scored on its own observable
  target (predicted vs actual EV minutes, PP minutes, EV and PP shot rates;
  count shape on settled lines), and a swap is accepted when the assembled
  model is no worse than production and its component is better on its own
  target. An ML model may live inside a component or correct the assembled
  total, but stays a separate, removable piece. The first ablation is
  reported both ways: as features added to V2 and as the component total.
- **Ablation results 2026-11-15** (operator "run the p2.52 ablation test";
  `backend/nhl/scripts/research_nhl_sog_situation_ablation.py`, read-only;
  output `artifacts/analysis/nhl/sog_situation_ablation_2026-11-15/`,
  git-ignored, with SHA-256 manifests of the official `skater/powerplay` and
  `skater/penaltykill` responses, 573 dates each). Situation data known for
  99.99% of training rows. Poisson log loss (paired vs A, 95% interval):
  | Model | Holdout 2026-01..04 (24,213) | Live 2026-10-25..11-14 (5,208) |
  |---|---|---|
  | A production recipe (V2) | 1.52965 | 1.52177 |
  | B + situation split | 1.52969 (+0.00004, -0.00085 to +0.00093) | 1.52319 (+0.0014, -0.0004 to +0.0031) |
  | C + tonight's PP minutes | 1.52907 (-0.00057, -0.00162 to +0.00045) | 1.52374 (+0.0020, +0.0007 to +0.0034) |
  | D components only (no fitted model) | 1.53643 (+0.0068, +0.0048 to +0.0088) | 1.52764 (+0.0059, +0.0022 to +0.0095) |
  - Adding situation inputs to the all-in-one model does nothing (B) or
    slightly hurts live (C): the model already has the information through
    its overall rates.
  - The components alone (D), a first crude version, are 0.006 worse than V2.
    The miss has a visible cause: D's slope of actual on predicted is 1.05
    holdout / 1.07 live (predictions too compressed). Its shrinkage (180 EV
    minutes, 30 PP minutes toward the league rate) is too strong, so
    top-unit players come out low (live 3+ PP band 2.31 vs actual 2.47) and
    light ones high. Tuning that shrinkage is the first component to fix.
  - Component targets: EV minutes from the last-10 mean, MAE 1.9 min,
    correlation 0.77; PP minutes from the last-10 mean MAE 0.73 / 0.75,
    correlation 0.72 / 0.74; tonight's PP minutes (share x expected team PP)
    slightly better, MAE 0.71 / 0.74, correlation 0.73 / 0.75. Minutes are
    the larger source of error than rates.
  - IMP-034 band (P(over 1.5) .45-.60) live: A 46.8% vs 52.3%, B 47.1%, C
    48.0%, D 46.9%. No variant closes it.
  - Next component steps (not started): choose the shrinkage by holdout fit
    for the EV and PP rate components; a minutes component that uses
    projected lineups (P2.47) when available; then reassemble and compare
    with V2.
- **Next steps run 2026-11-15** (operator: "proceed in order listed": 1 Points
  PP component, 2 SOG component shrinkage, 3 minutes).
  - **1, Points PP component** (`backend/nhl/scripts/research_nhl_points_pp_component.py`,
    read-only; output `artifacts/analysis/nhl/points_pp_component_2026-11-15/`).
    Official `skater/powerplay` per player-game (ppPoints, ppGoals,
    ppTimeOnIce; known for 99.99% of rows). PP points rate shrunk to the
    league rate by position with 160 PP minutes (chosen on 2023-24 training
    rows; grid 20-1280, interior optimum). Against production `c940ae2f` on
    the same rows, log loss x1000 at 0.5 / 1.5 / 2.5:
    | Model | Holdout 2025 (47,023) | Live 11-01..11-14 (3,536) |
    |---|---|---|
    | P1 production + PP inputs | -0.49 (-0.92 to -0.09) / -0.46 (-0.79 to -0.14) / -0.10 | +0.39 / +0.11 / -0.10 (all span zero) |
    | P2 non-PP model + PP points component | -0.16 / -0.21 / +0.11 (span zero) | -0.97 (-2.74 to +0.94) / -1.54 (-3.31 to +0.32) / -0.32 |
    Top-unit (3+ PP min) P(1+ point): actual 57.8% holdout / 59.2% live;
    production 55.2 / 54.5; P2 56.0 / 56.6 (live log loss 0.6738 to 0.6652).
    P2 narrows the top-unit miss but overpredicts the 1-2 min band (holdout
    37.5% vs 36.4%). Component targets: PP points component vs actual PP
    points MAE 0.16 / 0.18, correlation 0.34 / 0.37; tonight's PP minutes
    correlation 0.73 / 0.75. Reading: P1 is a small, real holdout gain not
    yet seen live; P2 moves the right way on the known miss. Neither is
    ready for production; both are shadow candidates (route A, 4 weekly
    evaluations) if the operator approves.
  - **2, SOG component shrinkage** (`backend/nhl/scripts/research_nhl_sog_component_shrinkage.py`,
    read-only; output `artifacts/analysis/nhl/sog_component_shrinkage_2026-11-15/`).
    Tuning the league-shrinkage weights on training rows changes nothing
    (best 180 EV / 20 PP minutes vs the ablation's 180 / 30; holdout gap to
    V2 0.0068 either way), so the earlier diagnosis (weights too strong) was
    wrong. The cause was the target: rates were pulled toward the league
    rate, while V2 also knows each player's own prior-season rate. Shrinking
    toward the player's own prior-season EV and PP rates (themselves shrunk
    to the league by 300 EV / 60 PP minutes), weights chosen on training
    rows (360 EV / 120 PP minutes; 120 is the grid's top), gives:
    holdout 1.53218 vs V2 recipe 1.52965 (gap +0.0025, +0.0009 to +0.0041,
    down from +0.0068); live 1.52315 vs 1.52177 (+0.0014, -0.0018 to +0.0041,
    not different); slope 1.003 / 1.000 (no longer compressed). PP bands
    within 1-3% of actual. Four readable pieces with no fitted learner now
    sit within 0.003 of V2.
  - **3, minutes**: scoped, not run. Minutes are the largest component error
    (EV minutes MAE 1.9). The lineup trial has 10 slates (2026-11-06..11-15);
    by its 11-30 review about 25 slates (~9,000 player-games). Test then:
    EV and PP minutes predicted from line number and PP unit (plus the
    last-10 mean) vs the last-10 mean alone, on each component's own target,
    then the reassembled SOG total vs V2.
  - **3, minutes test, pre-registered 2026-12-01** (operator "yes, p2.52"; ROI is the test and removing losing plays counts). Read-only,
    scratch `tmp/p252/`. Unit = the latest NHL.com capture before puck drop (pages re-parsed, previous-day articles left out); PP unit =
    latest Daily Faceoff capture (11-22 on). Player needs 5+ games this season. Fit 11-06..11-15, test 11-16..11-30, once.
    (a) EV minutes (TOI minus PP): OLS by position on the last-10 mean; + previous game; + projected unit. (b) PP minutes: the same, with
    PP1/PP2 fitted on 2025-26 starting units (`starting_lines_2023_2026.pkl`) and tested on Daily Faceoff. MAE, date-clustered SE. The bar is
    beating "last-10 + previous game". (c) SOG: V2 mean x (minutes with unit / minutes without), log loss at 1.5 and 2.5, all rows and
    two-sided, against V2 and the market. (d) ROI, traded lines first (SOG 1.5, then Points 0.5 from 11-17): model-market gap of 5+ points,
    $10 at the no-vig price, split by whether the minutes ratio is 5%+ against the model's side, 5%+ with it, or between; removal helps if the
    against group loses and the rest improves. Reported by side. Not a rule until repeated on new slates.
    **Result 2026-12-01** (scratch `tmp/p252/minutes.py`, run once; 13 test slates, PP part 8). (a) EV minutes MAE: last-10 1.834,
    + previous game 1.807, + projected unit 1.786 (-0.021, se 0.004: real, 1%). (b) PP minutes: 0.765 / 0.760 / 0.766 (+0.005, se 0.005:
    no gain); where the unit differs from recent use, -0.085 (se 0.030, 283). (c) SOG worse or level: 1.5 all +0.25 x1000 (se 0.40, 3,316),
    two-sided +0.35 (0.49, 1,539); 2.5 two-sided +1.67 (0.95, 1,168). V2 0.6683 vs market 0.6629 at 1.5 two-sided. (d) ROI at the no-vig price,
    5+ point gaps. SOG 1.5: against 12-10, +14.3% (se 10.3); rest 341-253, +2.9%; all 353-263, +3.3% (4.4). Points 0.5: against 20-20, -3.0%
    (12.0); rest 376-308, -1.7%; all 396-328, -1.8% (3.0). SOG 2.5: against 15-2, +39%; all 210-168, -3.3%. Removal finds no losers. The 5%
    threshold was rarely met (28 of 616 SOG 1.5 plays; the ratio's SD is 2.5%), so the removal test is weak; thresholds were not moved after.
  - Next after these: extend the PP prior grid past 120 minutes; put the
    tonight's-PP-minutes and own-prior pieces together with a learned
    correction on the assembled total (a removable piece) and compare with
    V2; decide with the operator whether any SOG or Points candidate runs as
    a shadow.


- Out-of-range team inputs (operator 2026-12-11, "check the graded data"; scratch `tmp/roi/sog_range_check.py`): V2 (HGB,
  flat beyond its training range, team shots/10 p99 35.2) expected SOG vs actual by `team_sf_10`, 10-26..12-10 (V2 rescored to
  11-14, live after; ~11,000 player-games). Actual/predicted stays 0.98-1.03 from 22 to 34; 34+ is 1.09 (SE 0.08; 126 rows,
  7 team-games). The 11-15..12-10 part alone is 1.32 (54 rows), all Carolina 12-03/05/08. Reading: the flat-top effect is in
  the predicted direction (volume understated, Unders favoured) but rare and small over the longer window; the opponent side
  (`opp_sa_10` 30-32: 1.07, SE 0.03, live window) matches the earlier finding that V2 under-reacts to the opponent (MATCHUP_SOG).
- Hybrid test (operator 2026-12-11 "test the hybrid using our data"; scratch `tmp/roi/sog_hybrid_test.py`, research only):
  V2 x exp(w . x) with small weights refit every slate on earlier graded games only (Gaussian prior sd 0.3), terms: player SOG
  per game updated after every game (half-life 10 games, 15 games of last season as prior), MATCHUP's opponent factor, the
  opponent's last-10 shots allowed, and V2's team/opponent shot inputs extended past the training range. Graded 11-16..12-10
  (23 slates, 5,988 player-games) against V2 and the live MATCHUP_SOG. Log loss vs V2 (x1000, slate-clustered SE about 0.5):
  MATCHUP -0.40 / -0.22 / -0.29 at 1.5 / 2.5 / 3.5; H_BOTH (rate + opponent) -0.33 / -0.32 / -0.32; with range extension
  -0.23 / -0.25 / -0.29; + last-10 opponent -0.02 / -0.50 / -0.44. None is clear of V2. Fitted weights: player rate +0.12..0.14
  (V2 already follows player form), opponent +0.18..0.23 (MATCHUP applies about +0.39), last-10 opponent -0.09..-0.31 (recent
  shots allowed overstate; they regress). Range extension changes 18 rows (all Carolina). ROI, model side EV 0%+, all SOG lines,
  all books / four books: V2 -0.8% / -0.9%, MATCHUP +0.9% / -0.2%, H_BOTH +0.1% / -0.7%, H_ALL +0.2% / +0.3%. Leaky-opponent
  band (`opp_sa_10` 30-32: actual/predicted V2 1.063) is fixed by none (MATCHUP 1.039, hybrids 1.06-1.09); stingy band
  overshoot: MATCHUP 1.035, H_BOTH 1.017. Reading: no case to replace MATCHUP with the hybrid; the dynamic player rate and the
  range extension add little; the leaky-opponent gap is not opponent volume and stays open.
- Opponent bend test (operator 2026-12-11 "test opponent bend"; scratch `tmp/roi/sog_bend_test.py`): V2 x F^e, F = MATCHUP's
  opponent factor, fixed e 0..0.6 (MATCHUP applies b_used - 0.43, about 0.38), plus e refit daily on earlier games (no prior).
  Log loss vs V2 (x1000), 11-16..12-10: e 0.2 -0.34 / -0.29, e 0.38 -0.53 / -0.44, e 0.5 -0.59 / -0.48 at 1.5 / 2.5 (SE about
  0.3-0.7); 10-26..11-15: 1.5 slightly worse with any e (+0.25 at 0.38), 2.5 better (-0.47). Daily-fitted e rose from about
  -0.1 (to 11-14) to +0.21 (12-10): the bend is not pinned down between about 0.2 and 0.5. By opponent-factor quintile
  (stingy to leaky), 11-16..12-10, actual/predicted: V2 0.978 .. 1.053, MATCHUP 1.012 .. 1.019. ROI, model side EV 0%+, all SOG
  lines, all books / four books: V2 -0.8 / -0.9 (live), -2.0 / -5.3 (early); e 0.38 +0.9 / -0.2, -2.2 / -4.4; e 0.5 +1.1 / +0.6,
  -0.6 / -3.6; e 0.6 +1.4 / +0.9, -0.4 / -4.0. Correction: the hybrid's smaller opponent weight (0.18-0.23) came from its prior
  pulling toward 0, and the "stingy overshoot" was read on the opponent's last-10 input; by the season factor MATCHUP is not
  overshooting. Reading: keep MATCHUP's bend; ROI leans larger (0.5) in both windows, log loss does not separate them, and the
  multi-season bend (0.78-0.86 total, 0.35-0.43 over V2) sits at MATCHUP's value.
### P2.53 Points goals + assists refit on corrected PP TOI (route B)

- Status: **REPLACED 2026-11-15** (operator "Yes, replace it"): production
  is `c940ae2f…` from the 2026-11-15 slate (operator: "we can run mannually
  instead of waiting until tomorrow. no points wagers were placed"); `8cda6061` is the one-step
  rollback (`CONTRACT_PATH = GOALS_ASSISTS_CONTRACT_PATH`).
- Cutover: `freeze_nhl_points_goals_assists.py --pp-stats-api` wrote
  `production_2026-11-15_pp_stats_api/` (artifact SHA-256 `369f3919…`,
  identity `c940ae2f4f2543f99a87ff83acb905477db25b5e6a85dea1d5a3b3061584d9c5`;
  same recipe, rows, labels, frozen totals and league rates; two refits and
  the artifact identical on the holdout; holdout vs `8cda6061` as above).
  Input-watch Points ranges regenerated from the corrected training frame
  (the file still named the older `fb701c67` frame). Routine-integration
  evidence (gate J) refreshed. Live parity on the 2026-11-15 11:30 capture
  (249 rows): 0 invalid, 0 ladder crossings, side flips 5 / 0 / 0 at
  0.5 / 1.5 / 2.5, mean |change| in P(1+) 0.013. The 11-15 05:45-11:30 runs used
  `8cda6061`; the manual 12:41 PT run (`nhldaily_20261115T204153782611Z_d56d86d4`) used `c940ae2f`, and every 11-15 game
  started after it, so each game's last pregame Points prediction is the new
  model; reports window Points by the identity each summary records.
- Open: top-unit (3+ PP min) players are underpredicted under both fits
  (P(1+) about 55% vs 58-59% actual); a PP-points component (P2.52 component
  path) is the candidate. IMP-037 retired with `8cda6061`.
- Script `backend/nhl/scripts/research_nhl_points_pp_corrected_refit.py`
  (read-only); output, git-ignored,
  `artifacts/analysis/nhl/points_hgb_pp_corrected_refit/pp_stats_api_refit_2026-11-15/`
  (including the candidate artifact and corrected training frame).
- Method: `mean_pp_toi_last10` recomputed from the corrected database with the
  live builder's window (last 10 strict-prior official-outcome games within
  120 days); window check: `mean_toi_last10` reproduced on 99.6% of training
  and 99.9% of holdout rows. Changed: 86,469 of 90,486 training rows (mean
  1.218 to 1.339) and 44,882 of 47,023 holdout rows. Every other input and
  label unchanged; production recipe (`fit_pair`); refit reproducible.
- Holdout 2025 (47,023, corrected PP inputs), corrected - old fit log loss
  x1000: 0.5 +0.10 (-0.24 to +0.47), 1.5 +0.21 (-0.10 to +0.53), 2.5 -0.05
  (-0.25 to +0.15). Live 2026-11-01..11-14 (3,536 graded player-games,
  latest pregame capture, PP recomputed; TOI window match 88% since live
  history is approximated from logs): 0.5 -1.18 (-3.29 to +0.90), 1.5
  +0.35, 2.5 +0.16, all intervals spanning zero. No better, no worse.
- PP bands (P(1+ point) model vs actual): top-unit 3+ min players are
  underpredicted under both fits (holdout 55.4% / 55.2% vs 57.8%; live 55.1% /
  54.5% vs 59.2%). IMP-037 (P(over) .45-.50, Unders overconfident live): old
  47.4% vs 50.0% actual over; corrected 47.6% vs 49.7%; small live band.
- Under the 2026-11-15 rule (a model trained on defective data is replaced by
  its corrected refit once it is no worse), the candidate qualifies; awaiting
  the operator's go-ahead to freeze and cut over.

### P2.57 Restore the 82 missing 2024-25 Utah games (part of the 3,471 missing player-game rows)

- Status: **APPLIED AND VERIFIED 2026-11-16** (planned on operator "Yes, plan it",
  after the P2.46 xG test could not use the 82 games).
- Cause (read-only, confirmed): the NHL gave the Utah Hockey Club team id 59
  in 2024-25 and the Utah Mammoth id 68 from 2025-26. `nhl.team_external_ids`
  maps only provider id 68 (to team 68, UTA). All 82 Utah games of 2024-25
  are in `nhl.games` (home/away team 68) but with `game_date` and
  `start_time_utc` NULL (every other 2024-25 game has a date) and no rows in
  `nhl.skater_game_logs_raw`; play-by-play shows `homeTeam.id` 59. They are
  about 2,950 of the 3,024 missing 2024-25 player-games (P2.45). The rest of
  the 3,471 (2023-24 137 in 136 games, 2024-25 about 70, 2025-26 310 in 252
  games) are scattered single rows with a different, undiagnosed cause.
- Not a global crosswalk: adding provider 59 -> team 68 to
  `nhl.team_external_ids` would give team 68 two provider ids, and the PP TOI
  conflict check (`pp_toi_source.py`, `official_team_mapping_status`)
  requires exactly one, so every current Utah row would become ambiguous.
  The restore translates 59 -> 68 inside its own script and records it.
- Steps (each write through the operator SQL editor block, guarded and
  all-or-nothing as in P2.45, with a rollback that removes exactly the
  inserted keys; populated values are never changed):
  1. Read-only manifest: official boxscore per game (82 public requests;
     play-by-play already fetched in
     `artifacts/analysis/nhl/points_onice_xg_2026-11-16/pbp_2024_missing/`),
     game date and start time, expected skater and goalie rows, and a check
     against `official_without_stored_row.csv`.
  2. `nhl.games`: fill `game_date` and `start_time_utc` for the 82 rows,
     only where NULL.
  3. Skater and goalie logs: new rows only (guard: no row exists for any
     key), from the boxscore (SOG, TOI, goals, assists, blocks; goalie
     saves and shots against), shot attempts from the play-by-play, PP TOI
     from the stats API `skater/timeonice` (the P2.45 source of record),
     team 59 written as 68.
  4. Verify: rows per game, team totals equal the boxscore, the P2.45 PP
     verify, then rerun the P2.46 xG test with the games included.
  - Frozen production artifacts and training frames are unchanged; the
    games enter training at the next refit.
  - Later, separately: diagnose the scattered ~520 missing rows.
- **Step 1 done 2026-11-16** (operator: "Yes, start step 1"; no database
  write). `backend/nhl/scripts/prepare_nhl_utah_2024_restore.py --fetch` /
  `--manifest`; output `artifacts/analysis/nhl/utah_2024_restore_2026-11-16/`
  (82 boxscores with manifest, `games.csv`, `skater_rows.csv`,
  `goalie_rows.csv`, `reproduction_check.csv`, `summary.json`).
  - 82 games, all final, 2024-10-08..2025-04-15; play-by-play for all 82.
  - 2,952 skater rows (18 per team-game) and 172 goalie rows (164 starters,
    8 relief); none present today. 2,916 of the skater keys are on the
    P2.45 missing list; the other 36 are one game (2024020333, 2024-11-24,
    the only game that date, so the P2.45 evidence never fetched it); its
    PP TOI was fetched per game (`pp_extra/`), so PP TOI is known for all.
  - Team SOG totals equal the boxscore in all 164 team-games.
  - One player is not in `nhl.players` (8484910, a goalie): the insert
    needs his player row first (foreign key).
  - Reproduction check (6 stored 2024-25 games rebuilt with the same code,
    216 rows): TOI, PP TOI, shot attempts and game date equal 100%, SOG
    99.5%, SOG by strength 90-94%. Team ID matches 8% and points 62%:
    stored 2023-24 and 2024-25 rows carry legacy team IDs (91% not either
    team of the game, already noted in the Saves work) and points stored as
    0 for every row; 2025-26 on are correct team IDs with points NULL. The
    restored rows use correct team IDs and leave goals, assists and points
    NULL, as current ingestion does.
  - Next: step 2 (games dates) and step 3 (player row, then skater and
    goalie rows) as guarded editor blocks with rollbacks.
- **Steps 2-3 prepared 2026-11-16, not executed** (operator: "Yes, prepare
  them"). `prepare_nhl_utah_2024_restore.py --build` writes, git-ignored,
  under `artifacts/analysis/nhl/utah_2024_restore_2026-11-16/sql/` (digests in
  `sql_summary.json`):
  - `editor_1_games.sql` (SHA-256 37410b27...): fills `game_date` and
    `start_time_utc` for the 82 games; every game must be NULL in both with
    its pinned home/away teams or the cast raises (all-or-nothing).
  - `editor_2_player_logs.sql` (529fa009..., 288 KB): refuses unless all 82
    games are dated and no skater or goalie row exists for them; adds player
    8484910 (Victor Ostman, G, team 55); inserts 2,952 skater rows (TOI, PP
    TOI, SOG, attempts, SOG by strength, blocks, hits; goals/assists/points
    NULL as current ingestion) and 172 goalie rows (TOI, shots faced, saves,
    goals allowed, start flag); then checks exact counts and that every row's
    team is one of the game's two teams.
  - Both run as `postgres` with `proppadia_nhl_ingest` granted, SET LOCAL
    ROLE, reset and revoked inside the transaction (ingest holds INSERT on
    every column used and UPDATE on the two `nhl.games` columns).
  - Rollbacks: `rollback_1_games.sql` (ingest role, clears the two columns
    only where they hold the restored values); `rollback_2_player_logs.sql`
    is owner-level, because no restricted role holds DELETE on these
    tables; for use only on the operator's decision.
  - Read-only check `backend/nhl/sql/repairs/verify_nhl_utah_2024_restore.sql`;
    before (2026-11-16): 82 games, 0 dated, 0 skater, 0 goalie rows, player
    absent. Sanity: no PP TOI above TOI, no saves above shots; one skater
    row's SOG by strength differs from the boxscore SOG by one (play-by-play
    vs boxscore, as in the reproduction check). Tests
    `backend/nhl/tests/test_prepare_nhl_utah_2024_restore.py`.
- **Applied 2026-11-16** by the operator (SQL editor, blocks 1 then 2).
  Verify after: 82 games, 82 dated, 2,952 skater rows, 172 goalie rows,
  0 off-team, 0 PP above TOI, 0 PP NULL, player 8484910 present.
  Independent read-only check (research login): all 2,952 stored skater rows
  equal the manifest on team, TOI, PP TOI, SOG and shot attempts; all 82
  dates equal. The P2.45 missing-row list drops from 3,471 to 555 (the
  scattered rows, still undiagnosed). The games enter model training only
  when training frames are rebuilt (next refit); the frozen research frames
  used by the P2.46 tests do not include them.
- **Pre-refit checks, 2026-11-16** (operator: "this is a data correction ...
  proceed with listed items"):
  - Legacy team IDs: the training build already binds every 2023-24 and
    2024-25 row to the game's home or away side by `is_home`
    (`run_nhl_points_hgb_pp_corrected_refit.bind_canonical_team`; 85,440
    rows rebound, 2,192 legacy-ID collisions resolved), so team inputs do
    not read the stored legacy IDs. No change needed.
  - Training frames rebuilt from the database with the Utah games:
    `backend/nhl/scripts/rebuild_nhl_points_training_frames.py` (read-only;
    output `artifacts/analysis/nhl/points_training_rebuild_2026-11-16/`; Utah
    labels from the official boxscores). Training 93,438 rows (2,952 new,
    all in Utah games; 90,486 shared with the P2.53 frame), 2025-26 47,023.
    Every feature difference traces to the Utah games: games-played counts,
    windows and prior-season rates of players who played them (opponents
    included), the league prior rates (all 2025-26 rates move slightly),
    and 472 team-shot inputs of players whose team played Utah in a game
    they sat out. Labels consistent; no row lost.
  - The 555 scattered missing rows (2023-24 137, 2024-25 108, 2025-26 310;
    83 players, 469 games, none in 2026-27; list
    `points_training_rebuild_2026-11-16/scattered_missing_rows.csv`): every
    player exists in `nhl.players` and has other stored games; 85% were not
    in `nhl.roster_status` for that game. The historical loader matched
    boxscore names to IDs through that table
    (`seed_skater_logs_for_date.roster_name_map`), so a player absent from
    it, or sharing a name (two Elias Petterssons, 51 rows in 2025-26), was
    skipped. Top: Liam O'Brien 75 (2023-24), Elias Pettersson (8480012) 51,
    Tyler Pitlick 34, Matthew Schaefer 33, Ben Meyers 31. The 2026-27 path
    matches by official player ID and has no missing rows. Open: restore
    them the same way as Utah (boxscores for 469 games), if the operator
    wants.

- SOG against teams that allow many shots, month-end recheck 2026-12-01 (operator "Yes, recheck it"; the 11-20 finding was V2 +6.2 [0.1, 12.2] at 1.5, 33
  games). Scratch `tmp/roi/leaky.py`; opponent raw season-to-date shots against, 5+ games, bands as before; over hit minus V2, 29+ minus under 27.5, game-clustered.
  - 1.5, all players: 2025-26 +2.3 (0.5); 2026 10-01..11-20 -0.4 (1.1); 11-21..30 (new slates) +5.5 (2.1), all 2026 +0.8 (1.0). Priced: +1.4 (1.1), +0.2 (1.7),
    +6.5 (3.2), all 2026 +1.5 (1.5). 2.5: 2025-26 +1.7 (0.4), 2026 +0.9 (0.8). So V2 is a little low on Overs against 29+ teams (about 1 to 2 points), not 6;
    the 6-point finding was a small, late sample, and the last ten slates repeat it at 34 games. The shadow (MR) does not change it (+1.0 at 1.5 in 2026).
  - Market and ROI: the market is not fooled. Against 29+ teams (2026, best of all books) Under won minus market +0.1 (1.5) and +0.3 (2.5); Under any -2.9 (3.2)
    and -1.5 (3.5), V2 EV 0+ +1.3 (3.2) and +1.2 (4.6). The worst Under groups in 2026 are under-26 opponents (-7.0 (3.1) at 1.5, any side), not 29+. Last
    season 29+ -8.2 (2.3) any against -6.3 to -7.9 elsewhere: no separation.
  - Reading: no removal rule, no filter. A model pass-through is not built (the opponent block failed the holdout, P2.73). Closed as a removal candidate.
  - 29 is not a tested threshold (operator 2026-12-01: "29 was an example used one day ... from observation not testing"). Without a cutoff (scratch `sa_slope.py`),
    over hit minus V2 per extra opponent shot allowed: 2025-26 1.5 +0.46 (0.11) points all, +0.29 (0.22) priced; 2026 -0.03 (0.17) and -0.04 (0.28). Gaps at
    28.5 / 29 / 29.5 / 30 / 31 (priced 1.5): 2025-26 +1.8 / +1.9 / +1.9 / +0.9 / +2.1 against 0.5-1.0 elsewhere; 2026 +1.5 / +1.7 / +1.4 / +1.8 / -2.5. Not a
    step at 29: a slope last season, nothing this season. Any use of 29 is a label only.

- Why projected lineups lose the starting-card gain, 2026-12-01 (operator "Yes, look into it"). Scratch `tmp/roi/{units,card,card2}.py`. MR (P2.74) plus one card part,
  Poisson x1000 against MR: 2025-10..12 / 2026-01..04 / 2026 to the latest shift charts.
  - Full card -1.84 (0.55) / -1.99 (0.59) / -2.84 (0.65). Most of it is the line or pair number, which is ranked by first-period 5v5 ice time, an in-game result:
    unit from the whole game -5.09 / -4.58 / -4.77, first period -1.39 / -1.65 / -2.04, first 6:40 -0.20 / -0.78 / -1.18, first 3 minutes -0.07 / -0.76 / -0.02.
    The gain grows with how much of the game is seen. The "starting card" was a partly in-game card, not the coach's card at puck drop.
  - Strictly-prior substitutes: last game's unit and PP1 -0.38 (0.41) / -0.47 (0.39) / -0.77 (0.41), last-5 -0.17 / -0.38 / -0.83, PP1 in the first 60 PP seconds
    -0.51 (0.44) / -0.76 (0.35) / -1.35 (0.50) (also in-game, smaller), linemates -0.36 / -0.38 / -0.80.
  - Reading: the research gain was mostly not available before puck drop, so a projection could not earn it, and the arm trained on it (`SOG_CARD_TOT`, P2.44)
    leaned on a card more informative than the one it gets live; that fits its being worse than V2. Alternative not excluded: the first 3 minutes rank is noisier,
    so part of the growth is signal. Corrects P2.44's and P2.60's "the starting card is the largest SOG input" and the P2.75 upper bound. What is left pregame is
    about 0.5 to 1. `SOG_CARD_TOT` RETIRED after slate 2026-12-01 (operator "Yes, retire it"; `ARM_LAST_SLATE`); the 11-24 deployment, line-rate and totals tests that include the card carry the same flaw.
- Short-NHL-stint recheck (P2.33, due month end), 2026-12-01 (operator "run"). Scratch `tmp/roi/{stint,stint2}.py`; prior-season NHL games 1-50 by group; V2 and MR
  (P2.74) rebuilt predictions, 10-01..11-30, and 2025-26 out of sample.
  - Projection: V2 runs high on these players when it projects 1.8-2.5 shots: 2026 1-20 games 0.85 (0.10, 89 rows, 9 players), 21-50 0.87 (0.04, 126 rows, 10 players),
    51+ 1.00; 2025-26 0.90 (0.06), 0.96 (0.03), 1.02. At 2.5+ the data are 12 rows (2 players) and 52 (4): 0.65 and 0.94. All projections 1.02 and 0.99.
    The shadow changes nothing here (0.85 / 0.87). Rookies 1.00. New slates from 11-03: 21-50 at 1.8-2.5 0.80 (0.08).
  - Market, not only the model (best of all books, 1 pm): at 2.5 the Over lost and the Under won in both seasons. 1-50 games: 2026 Over -17.9 (6.7 by player,
    220 plays), Under +8.7 (4.1, 165); 2025-26 Over -28.0 (5.8, 231), Under +17.5 (4.2, 218). Won minus market -6.8 / +7.2 and -11.7 / +11.9 points. Four books 2026:
    Over -22.7 (6.9), Under +7.1 (4.2). Negative for the Over and positive for the Under in every month of both seasons (8 of 8). Without the group's three
    best Under players +3.5 (2026) and +11.5 (2025-26). 22 and 15 players, so a few names carry much of it. SOG 1.5: Over -2.9 / -6.8, Under +1.6 / -0.2: nothing. 51+ games: none.
  - Reading: the best-supported price-side SOG lead found in this review, found after about 40 cuts, so prospective only. Proposed, not applied: (a) paper-track
    SOG 2.5 Under for players with 1-50 last-season games from 12-02; (b) removal rule for their 2.5 Overs, tested on the same new slates. Review 12-31.
  - Operator 2026-12-01 "Yes, track it": both rules pre-registered as P2.76.

### P2.122 Points as team goals x involvement share (research, 2026-12-11)

- Operator 2026-12-11: "let's build a new model using untried approaches" -> Points. Already tried and not repeated: goals and
  assists split (P2.39, production structure), stronger shrinkage (P2.55), implied team goals and on-ice goals as HGB inputs
  (P2.55, P2.46), logistic / ordinal / zero-inflated (architecture bakeoff). New here: the structure itself.
- `backend/nhl/scripts/research_nhl_points_team_goal_share.py` (output `artifacts/analysis/nhl/points_team_goal_share/2026-12-11/`):
  points ~ Poisson(expected team goals x the player's points per team goal). Team goals = league rate this season to date
  (plus 300 team-games of last season) x team offense x opponent defense (30 games of last season's ratio) x home. Share =
  his decayed points per team goal (half-life 60 games, 0.8 carried over a season break) shrunk by 32 team goals to his role
  (position x TOI band x PP TOI band, earlier seasons only), times (TOI last 3 / usual TOI)^0.5. No HGB, no calibration, no
  market input; parameters chosen on 2024-25 only, then frozen.
- Level: team goals expected vs actual 0.99-1.01 every season; Points actual / predicted by month 0.97-1.03 in 2025-26 and
  2026-27 (2f0824cf 1.01-1.11, MATCHUP_SEASON 1.01-1.07). The rising-conversion miss (P2.46) is gone.
- Ranking is weaker: lowest fifth of expected points under-predicted (1.09 holdout, 1.17 live), middle fifth over (0.91 live).
- Log loss x1000, 0.5 / 1.5 / 2.5 (slate-clustered SE): 2025-26 holdout vs 2f0824cf +0.91 (0.80) / +0.39 / +0.04; live 10-07..12-10
  vs 2f0824cf -9.71 (2.63) / -6.04 (2.62) / -2.21 (1.34); 11-16..12-10 vs MATCHUP_SEASON +0.67 (1.44) / +1.30 (1.34) / +0.83 (0.74),
  level with MRL at 0.5. Two-sided 0.5 vs market (all books): TGS 0.6480, MATCHUP_SEASON 0.6477, market 0.6474.
- ROI, model side EV 0%+, all Points lines, 11-16..12-10, all / four books: TGS -1.5% / -1.6%, MATCHUP_SEASON +2.6% / +1.9%,
  MRL +0.1% / +0.2%, 2f0824cf -2.3% / -2.4%.
- Reading: the structure fixes the level, the HGB models rank players better. Next (proposed, not run): HGB within-team shares
  scaled to TGS team-points level (the model's own level, no market), and a depth-player role fix for the bottom fifth.
- Combined test (operator 2026-12-11 "Yes, test it"; same script, `combined()`): each team-game's TGS expected points split
  among its players by an HGB's shares. On MATCHUP_SEASON and on MRL the result is identical (MATCHUP's opponent factor is one
  number per team-game, so the shares match): the combination replaces MATCHUP's opponent step with TGS's team level.
  - Log loss x1000 at 0.5 / 1.5 / 2.5: 11-16..12-10 combined vs MATCHUP_SEASON -0.68 (1.15) / +0.16 (0.50) / +0.39 (0.43),
    vs MRL -1.92 (1.38) / -0.61 / +0.06; 2025-26 holdout on 2f0824cf -0.33 (0.60) / +0.35 / +0.24; 10-07..12-10 on 2f0824cf
    -4.01 (1.66) vs 2f0824cf but worse than TGS alone (0.5970 vs 0.5927).
  - Two-sided Points 0.5 vs market, 11-16..12-10: combined 0.6464 vs market 0.6474 (all books), 0.6694 vs 0.6715 (four books);
    MATCHUP_SEASON 0.6477 / 0.6711. First Points model under the market at 0.5 in this review.
  - ROI, model side EV 0%+, 11-16..12-10, all / four books: Points 0.5 combined Over +5.0 / +7.0 (1,562 / 1,215), Under +3.0 /
    +1.5 (1,446 / 1,008), about +4.0 / +4.5 overall vs MATCHUP_SEASON about +1.9 / +2.2. All lines: combined +1.0 / +0.9 vs
    MATCHUP_SEASON +2.6 / +1.9; the gap is the 2.5 Over (combined -29.8% on 320 plays vs +37.8% on 146) and 1.5 Over.
  - Reading: better at the traded 0.5 line on log loss, the market and ROI; worse on high-line Overs, where TGS's team spread
    (strong offenses) pushes top players up. Open: why the team spread overshoots at 2.5; bottom fifth still 1.10.
- Fix for 1.5 and 2.5 (operator 2026-12-11 "attempt a fix for 1.5 and 2.5"): team total = H x r x (T / (H x r))^alpha (H, T =
  HGB / TGS team-game totals, r = slate TGS / HGB). alpha chosen on 2025-26 at 1.5 + 2.5 = 0.25 (holdout vs 2f0824cf
  -0.78 / -0.58 / -0.28 x1000, SE 0.41 / 0.26 / 0.20). Live 11-16..12-10 on MATCHUP_SEASON shares (FIX_MS) vs MATCHUP_SEASON:
  -0.65 (0.78) / -0.04 (0.38) / +0.13 (0.25); the live grid itself prefers alpha 0.5-0.75 (not used). Top band (1.1+) 2.5:
  predicted 14.1% vs actual 13.7% (combined 14.2 vs 11.4). Over picks, all books EV 0%+: 1.5 FIX 748 plays, won 158, model
  162, price 146, ROI +9.6% (SE 9.0) (combined +3.5%, MATCHUP +8.2%); 2.5 FIX 266, won 18, model 25.9, price 22.3, -12.0%
  (SE 22.6) (combined -29.8%, MATCHUP 14 of 14 expected, +37.8%, SE 38.4). Points 0.5 gives some back: Under +0.4% (combined
  +3.0%). Reading: 1.5 fixed (wins match the model); 2.5 better but its picks still win less than the model says, on samples
  too small (SE 23-38 points) to separate the models.
- Separate per-line models (operator 2026-12-11 "Test separate per-line models against this one"; 0.5 carries most wagers,
  so 0.5 must not give ground; `backend/nhl/scripts/research_nhl_points_per_line.py`, output `.../2026-12-11/per_line/`):
  - PL: one HGB classifier per line on 2f0824cf's 14 inputs, training rows and tree settings; PL_T: + TGS expected points and
    team total. Holdout vs 2f0824cf x1000 at 0.5 / 1.5 / 2.5: PL +0.78 / +0.24 / +0.87, PL_T +0.21 / +0.21 / +0.64. Live
    11-16..12-10 vs MATCHUP_SEASON: PL +8.66 (1.97) / +4.34 / +2.09, PL_T +4.62 (1.09) / +4.07 / -0.26. Points 0.5 ROI (all / four
    books, EV 0%+): PL -3.6 / -3.6, PL_T -4.4 / -4.8. Rejected: per-line classifiers lose at every line, 0.5 most.
  - PLA: the combined model with its team setting chosen per line on 2025-26 (0.5: 0.5; 1.5 and 2.5: 0.25). Live vs
    MATCHUP_SEASON -0.75 (0.87) / -0.04 / +0.13. Points 0.5 ROI: PLA +3.1 / +4.4, setting 1 (CMB) +4.0 / +4.6, FIX (0.25) +2.0 /
    +3.2, MATCHUP_SEASON +1.9 / +2.1. 1.5: PLA +4.4 / +0.7 vs MATCHUP_SEASON +1.7 / +0.4. 2.5: PLA -4.8 / -1.4 vs MATCHUP_SEASON
    +8.7 / +5.3. Two-sided 0.5 vs market (all books): PLA 0.6465, CMB 0.6464, market 0.6474, MATCHUP_SEASON 0.6477.
  - Reading: one model per market holds; separate per-line models are worse. At Points 0.5 the combined model (setting 0.5 or 1)
    beats MATCHUP_SEASON; at 2.5 MATCHUP_SEASON stays ahead on few plays.
- Shadow (operator 2026-12-11 "setup combined shadow for 0.5, 1.5"; 2.5 already production MATCHUP_SEASON):
  `backend/nhl/points_team_goal_share.py`, arms TGS_COMBINED (read at 0.5) and TGS_COMBINED_A025 (read at 1.5); research
  script now imports the module (per-line report identical before and after). Live TGS equals the research exactly (12-10).
  The research team sums used the players who actually played; live uses the skaters of the team's previous game (top-18 by
  the HGB was tried first: 11-15 of 18 matched, combined +3.7% off). Live vs research combined: median 0.0% / 0.2%, p10-p90
  about -1% to +1.5% (12-10, 12-05). Scored 77 captures 11-16..12-11. Graded 11-16..12-10, 23 slates, 6,419 player-games, log
  loss vs the capture model x1000: 0.5 TGS_COMBINED -5.93, MATCHUP_SEASON -5.41; 1.5 A025 -2.90, MATCHUP_SEASON -2.76.
  Two-sided 0.5: TGS_COMBINED 0.6475, MATCHUP_SEASON 0.6486, market 0.6483; 1.5: A025 0.3841, MATCHUP 0.3843, market 0.3893.
  ROI EV 0%+, all / four books: 0.5 TGS_COMBINED +3.6 / +4.1 (3,007 / 2,218), MATCHUP_SEASON +1.9 / +2.1; 1.5 A025 +3.9 /
  +0.6 vs +1.7 / +0.4; 2.5 MATCHUP_SEASON +8.7 / +5.3, TGS_COMBINED -12.0 / -4.3. Weekly review reads it (register).
- Big Under calls, 2026-12-11 (operator: "Yes, check TGS", after the slate-size rerun found the Points 0.5 loss in lines the
  model puts 6+ pts below market). Same 23 slates, two-sided 0.5 lines at the best price (all books 4,282, four 2,896). Level:
  hit 43.3%, market 43.2%, TGS_COMBINED 42.7%, MATCHUP_SEASON 41.5%, MRL 41.4%. TGS makes fewer big Under calls (526 lines 6+
  below vs 640) but keeps 68% of MATCHUP's (59% four books); on MATCHUP's 640 it says 32.2% vs 31.0%, market 39.6%, hit 36.1%.
  Under ROI EV 0%+, all / four books: TGS +1.6 / +0.2 (1,573 / 1,093), MATCHUP +0.2 / -0.2, MRL -2.6 / -3.4; by slate size
  (1-7 / 8-11 / 12+, 12 / 4 / 7 slates) TGS +8.0 / -7.7 / +2.4, MATCHUP +7.1 / -9.1 / +0.4. In this window the weak bin is 8-11
  (MATCHUP 6+ below: 31.3% vs hit 44.2%), not 12+ (30.7% vs 34.5%). Reading: TGS trims the big Unders through its higher level,
  not a different view of those players; the big-Under miss stays open. Scratch `tmp/roi/tgs_big_unders.py`.
- Why the big-Under players hit more, 2026-12-11 (operator: "Find why the big under players hit more."). Rows: production
  Points 0.5 lines with 2+ books two-sided, 10-10..12-10 (6,974; 1,903 with the model 6+ pts below market). Own history from
  the TGS loader (this season to the day before, 2025-26, 2023-24 on). Big-Under players score 0.61 pts/game this season,
  0.62 last, 0.62 last 10 (Poisson P(1+) ~46%); they hit 49.8%, market 48.2%, model 36.7%.
  - October model `a53f43d5`: 55% of its lines were big Unders, priced at 0.80x the player's own rate (players with 5 or fewer
    games this season 0.65x). Retired; later models' few-game lines are not low (87 lines hit 28.7%).
  - Opponent defense, later models: model / own rate flat by opponent goals-allowed third (0.985 / 0.984 / 0.999) while the
    market rises (0.98 / 1.03 / 1.12) and hits follow (47.3 / 48.8 / 50.9%); 54% of big-Under lines faced the leaky third.
    11-16..12-10 (3,080 lines, all-books best price), leaky minus stingy P(1+) in pts: hit +2.5, market +1.8, 2f0824cf -2.7,
    MRL -0.5, MATCHUP_SEASON +2.3, TGS_COMBINED +3.7. Production from 12-10 (MATCHUP_SEASON) carries the opponent.
  - Left after the opponent: MATCHUP's 355 big-Under lines hit 43.4%, model 36.8%, market 45.2%. Lower-usage players (TOI
    16.4 vs 18.6, PP 1.8 vs 2.5 min, 0.54 pts/game) priced at 0.84x this season's rate (ties 0.99x). Plus a model level ~2 pts
    low on every opponent third (P2 rising-conversion note).
  - Side finding: PP time up 1+ min over the last 3 games vs the season (328 lines) hit 56.1%, market 49.5%, MATCHUP 48.0%,
    TGS 50.0%; neither the model nor the market credits the jump. 23 slates, not yet checked on 2023-25.
  Scratch `tmp/roi/big_under_why{,2,3,4}.py`.
- PP jump on history, 2026-12-11 (operator: "Yes, test it"). Reading fixed first: real if the "up 1+ min" group beats its model by
  2+ SE more than the "flat" group in both out-of-sample 2025-26 windows. Data note: the restored 2023-24 / 2024-25 player-game file
  (`pm.LAST_SEASON`) has PP TOI averaging 0.34 / 0.30 min a game (2025-26: 1.30), so the TGS-baseline check could not use those
  seasons; the database values behind P2.96 were used instead. Baseline PROD_MRL (P2.96 `predictions.pkl`; it already has
  pp_last1 / pp_last3 / pp_hl30 / pp_up), jump = pp_last3 - pp_hl30. Up 1+ minus flat, hit minus P(1+), pts (SE):
  2025-10..12 +3.2 (1.1, 3.0 SE, n 2,307); 2026-01..04 -0.5 (1.2, n 1,894); 2026-10..11-30 +3.5 (1.3, 2.7 SE, n 1,616).
  **Fails the rule** (Jan-Apr). By month: Oct +1.2, Nov +5.0, Dec +3.1 (2025); Jan -0.6, Feb +2.3, Mar -1.5, Apr +0.2;
  Oct +3.4, Nov +4.3 (2026), each SE about 2. Larger for players already on PP (PP1 +4.0 / +0.4 / +4.1; new to PP about 0).
  Reading: a first-half-of-season lean, not a demonstrated input; one guess (untested) is that pp_hl30 still carries last
  season early on. TGS baseline, 2025-26 +1.6 (2.0 SE), 2026 +5.7 (3.3 SE). No change made. Scratch
  `tmp/roi/pp_jump_history.py`, `tmp/roi/pp_jump_mrl.py`.
- TGS PP TOI fix, 2026-12-11 (operator: "Yes, check it"). The restored 2023-25 file's `same_game_realized_pp_toi_minutes` is the
  pre-correction value (McDavid 0.29 / 0.27 min a game in 2023-24 / 2024-25; official report 3.41 / 3.19); its `mean_pp_toi_last10`
  matches it. Only TGS read it (MATCHUP_SEASON and the SOG matchup read points, goals and teams). TGS now takes past seasons' PP TOI
  from the hash-checked official powerplay report (`research_nhl_points_pp_component.pp_table`, P2.114's source; 2023 / 2024 / 2025
  means 1.37 / 1.24 / 1.32, 0.5% missing in 2025). Research rerun: the 2024-25 tuning moves to HL 30, K_Q 64 (was 60, 32); alpha
  stays 0.25. 2025-26 holdout TGS minus 2f0824cf x1000 at 0.5 / 1.5 / 2.5: -0.38 / -0.00 / -0.06 (was +0.91 / +0.39 / +0.04).
  Live combined on MATCHUP_SEASON at 0.5 vs market (all books): 0.6468 vs 0.6474 (was 0.6464). Shadow updated to the new settings
  (summary `pp_source`), first outputs kept in `tmp/tgs_shadow_before_ppfix/` (152 dirs), 11-16..12-11 re-scored. Graded
  11-16..12-10 x1000 vs the capture model: 0.5 TGS_COMBINED -5.57 (was -5.93), MATCHUP_SEASON -5.41; 1.5 A025 -2.88 (was -2.90).
  Two-sided 0.5 0.6479 (was 0.6475), MATCHUP 0.6486, market 0.6483. ROI EV 0%+, model's side, all / four books
  (`tmp/roi/tgs_shadow_roi.py`): 0.5 TGS_COMBINED +3.6 / +3.6 (3,226 / 2,350) vs MATCHUP_SEASON +2.2 / +1.8; 1.5 A025 +3.0 / +1.4 vs
  +1.6 / +0.3; 2.5 MATCHUP_SEASON +10.3 / +7.1. The per-line research (`research_nhl_points_per_line.py`, FROZEN) still records the
  pre-fix settings; its rejection of per-line classifiers did not rest on TGS.
- League scoring rate, 2026-12-12 (operator: "i would expect the model to drag in the short term and adjust to trending", then
  "Yes, test the league scoring input rate"). Not re-run: P2.101 (rate as a tree input), P2.110 (one-for-one rolling 30-day scale)
  and P2.111 (7 / 30 / 100-day and season-to-date windows) all failed on 2016-17..2026-27. TGS's team goals already carry a
  season-to-date league rate anchored on 300 team-games of last season, so the live shadow is the working form. Level, actual /
  expected points per player-game, graded shadow rows 11-16..12-10 (6,419): actual 0.487 / 0.446 / 0.473 / 0.497 by week
  (11-16, 11-24, 12-01, 12-07 starts); MATCHUP_SEASON 0.455 / 0.452 / 0.453 / 0.458 (ratio overall 1.042), TGS_COMBINED 0.470 / 0.467
  / 0.467 / 0.471 (1.010), MRL 1.044, 2f0824cf 1.070. TGS closes about three-quarters of the level gap and does not chase the weekly
  swings (P2.110's failure). Next step is the operator's: TGS_COMBINED at Points 0.5 (Sunday review or sooner).
- League rate scale on production, run 2026-12-12 (operator: "why do results keep returning to past tests that were unproven",
  then "Yes, run it."). Pre-registered in chat: arm = model mean x league points per player-game over the window (strictly prior)
  / the training seasons' rate; W30 (12,000 player-games), W100 (40,000), STD (season to date + 12,000 at last season's rate). Live
  MATCHUP_SEASON (train level 0.4550, 2023-26) on graded slates 11-16..12-10; holdout PROD_MRL (0.4522, 2023-25) on 2025-26. Pass:
  live 0.5 EV 0%+ ROI beats production at all and four books, live log loss not worse by 2+ SE, holdout not worse by 2+ SE.
  League rate by season 0.4554 / 0.4490 / 0.4602 / 0.4701 (2026 to date); live scales 1.02-1.04.
  - Holdout x1000 (SE) 2025-10..12 | 2026-01..04: W30 -0.03 (0.14) | -0.16 (0.18); W100 +0.16 (0.06) | -0.15 (0.10); STD +0.07
    (0.04) | -0.11 (0.06).
  - Live level (actual 0.4733; Dec 0.4819): production 0.4541, W30 0.4710, W100 0.4662, STD 0.4645, TGS_COMBINED 0.4686. Log loss
    vs production: W30 -0.23 (0.48), W100 -0.31 (0.37), STD -0.27 (0.31), TGS +0.17 (0.79).
  - 0.5 ROI EV 0%+, all / four books (December): production +2.2 / +1.8 (+3.7 / +3.0); W30 +1.8 / +2.0; W100 +2.6 / +2.3 (+4.5 /
    +4.6); STD +2.4 / +1.9 (+4.1 / +4.1); TGS_COMBINED +3.6 / +3.6 (+6.1 / +6.6). 1.5 all books: production +1.6, W30 -0.1, W100
    +0.8, STD +0.5. 2.5 all / four: production +10.3 / +7.1, W100 +9.1 / +11.8.
  - Verdict: STD **passes** (narrowly: +0.2 / +0.1 ROI at 0.5; holdout 2025-10..12 1.75 SE worse). W30 fails all-books ROI; W100
    fails the holdout (2.7 SE worse, 2025-10..12). Each scale moves the level about a third of the way and none follows December:
    the league's rate rose about 2%, the graded slates' scoring 6%. TGS_COMBINED leads every scale at 0.5. A STD shadow is a
    level-steering structure and needs the operator's approval. Scratch `tmp/roi/league_rate_scale.py`.

### P2.124 Points 0.5 Overs: the operator's last-60 look and recent rise

- Status: **CLOSED, no tag** 2026-12-12. Operator approved a watch tag ("Yes, add the tag") on a first result that was wrong; the
  corrected test does not support it, so nothing was built. No search, model or upload change.
- Correction: the first run (same day, "+14.7% rising with L60 above the price") read the Points capture's
  `source_input_01_official_outcomes_00.csv`, which holds this season only, so its "last 60" was 20-30 games. The rerun adds 2025-26 from
  `points_matchup_shadow.LAST_SEASON`; Hryckowian 31.7% and Benn 41.7% then match the NHL game logs.
- Test (`tmp/roi/points_last60.py`): MATCHUP_SEASON Overs 11-16..12-11 on the current search (EV 0-30 after fees). L60 = share of the last 60
  games with a point against the price paid; rising = last-10 share 10+ points above L60. Four books: all +2.8% (684, SE 3.8); L60 beats
  price 0.0% (380, 6.1), below +6.3% (304, 4.9); rising -0.3% (170, 11.5), steady +0.8%, falling +11.0% (150, 6.7); rising with L60 above
  the price -9.8% (86, 12.4), rising with L60 below +9.5% (84, 13.8). All books same order. EV 5+ +8.7% (243) vs EV 0-5 -0.4% (441).
- Operator's placed Points 0.5 Overs 12-02..12-11 (`tmp/roi/dec_station.py`; 58 of 62 priced by the retired model): L60 beats price 17-27,
  -$108.34; L60 below 14-3, +$80.58; rising 9-5, +$18.24.
- Read: neither look separates winners; passing an Over because last 60 is under the price gives up the half that did better.

### P2.123 Input watch: one-game ice time jumps while a regular is out (built 2026-12-12)

Operator 2026-12-12: "is an average best for a watch? these guys jump around too much." Raised by Scott Laughton (Under 1.5 called
supported on a last-10 average; he had played 16:39 against about 11:20 the night before with Byfield out, 6 shots; sold at -$0.43).
`tmp/roi/watch_toi_memory.py`, 2026-27 regular season to 12-11, outcomes from postgame reconciliation.
- Next-game minutes, mean miss (11,081 rows): last game 2.32, last 3 1.96, last 5 1.90, last 10 1.88, decayed half-life 3 games 1.84.
  A level is read best by an average; the last game alone is worst. Overall 27% of a one-game change is kept.
- After a game 3+ minutes above his prior-10 average, share of the jump kept next game: no regular out 25% (685), regular out then
  back 9% (91), regular out and still out 43% (365; 42-44% in both halves). SOG 1.5 Over against his own usual rate: +1.1 (SE 1.8),
  -3.1 (4.7), +4.6 (2.5); forwards +1.8 (2.3), -7.3 (6.6), +6.8 (3.3).
- Regular = same position group, 16+ minutes (forward) or 19+ (defense) over his last 10. "Still out" is read from who played, so it
  assumes the absence was known before the game. Not compared with the market price.
- Built 2026-12-12 (operator: "Yes, add it"): `input_watch.minutes_jumps`, JSON key `ice_time_jumps`, Highlights line and section. The
  averages stay. Replayed at original run times (`tmp/roi/try_jump_alert.py`; lineups from each slate's newest capture): 12-12 9 players
  (Laughton, Byfield doubtful), 12-11 0, 12-10 11, 12-09 4, 12-08 2, 12-05 19, 12-03 12.
- Against the market (2026-12-12, operator: "compare with market price"; `tmp/roi/jump_vs_market.py`; cached two-sided no-vig and best
  prices, slates 10-10..12-11; absence read from who played). SOG 1.5, regular still out, 175 plays, 107 players: Over won 54.3%, market
  53.1% (diff +1.2, SE 3.9), model 50.4%. ROI all / four books: Over -1.7 / +1.1, Under -7.0 / -11.0. The market already has the jump;
  blind Overs are no edge. SOG 2.5 (121): 38.8 / 35.9 / 32.5. Points 0.5 (240): 44.2 / 44.3 / 39.8.
  - Model 5+ under the market at 1.5: still out 62 plays, Over won 46.8%, market 48.1%, model 37.7%; Under ROI -2.7 / -10.4, against
    +3.4 / +3.8 for everyone else (1,413). Supports skipping the model's Under on flagged players (SE 13).
  - Model 5+ over the market, still out: 25 plays, Over won 44.0% against 59.7%; Over ROI -35.1 (SE 12.4). Few plays.
  - Regular back: 1.5 Over won 41.8% against 53.4% (55, SE 6.3; Under +11.7 / +0.9), but 2.5 went the other way (33, Under -22.7). Watch.
- Open: keep the running tally of flagged players at the weekly review.
- Fixed 2026-12-12 (operator: "Yes, fix it"): `collect_nhl_projected_lineups.tag_status` tagged "not expected to return" as RETURNS
  (12-12: Kucherov and Cirelli, both injured). Over the 1,413 saved status sentences 13 labels changed, all read and correct
  (`tmp/roi/returns_tag_diff.py`). The alert does not read these tags.

### P2.121 Daily W/L and ROI record (2026-12-10)

- Operator 2026-12-10: "so no daily w/l or financial reconciliation? yes that should be a daily record." Before this, every
  prediction was graded nightly (postgame reconciliation) but W/L and ROI at the price came only from the Sunday weekly
  evaluation; makes (Novig reconcile) and station wagers (8rain report) had their own records.
- Done: `backend/nhl/scripts/report_nhl_daily_record.py`, built by the daily run for the prior slate (README entry). First
  record 2026-12-09: model picks at the four books SOG 1.5 75-32 +11.6%, Points 0.5 77-30 +8.8%, SOG 2.5 -7.3%, SOG 3.5
  +9.4%, Points 1.5 -3.7%, Points 2.5 -7.7%, Saves -5.4%; station wagers 7-11, -$34.85.
- Open: Moneyline and Puck Line carry W/L only (no price in the shared row cache); add prices if the operator wants ML ROI
  daily. The Novig maker reconcile stays its own record.
- Station plays vs fading them, 2026-12-12 (operator: "again today siding with fade on station plays is favorable, a trend that
  is overtaking past and present model alignment"). Saved dailies 10-10..12-10 (12-11 not saved yet), SOG/Points W/L, 1,150
  plays; fade = other side at the best price before the prediction (priced on 86% all books / 82% four). Flat $1 ROI, play at
  its taken price vs fade all / four books: Oct -0.3 vs -9.0 / -9.4; Nov -3.0 vs +0.4 / -1.0; Dec -7.0 vs +8.5 / +9.4 (148);
  season -2.4 vs -1.7 / -2.3. Weeks: fade ahead 3 of 10 (11-01, 11-15, 12-06) and the week after each went back to the
  plays (0 of 2 carried); slate-to-slate fade-minus-play autocorrelation -0.22 (55 slates). Last three slates fade +4.3 /
  +19.0 / +48.1%. December by line: Points 0.5 Under fade +28.5% (19), SOG 1.5 Over fade +20.4% (38), Points 0.5 Over and SOG
  1.5 Under even. Reading: no lasting fade edge in this record; the December fade gain sits on Points 0.5 Unders, the model's
  known big-Under weakness (P2.122). Scratch `tmp/roi/station_fade.py`.
- SOG Over 1.5 on the current search, 2026-12-12 (operator: "shots over is dragging today down, which looks like a needed correction";
  `tmp/roi/sog15_over_search.py`; 10-25..12-11, model 57.1%+, edge 6-10 after a 1.5% fee, four books / all books). V2 (production) +6.7%
  (158, SE 5.7) / +1.5% (195); Oct +20.1, Nov 1-15 +12.0, Nov 16-30 +2.7, Dec -1.5 (44) at the four books. From 11-16 V2 +0.6% (90),
  MATCHUP_SOG +12.7% (70, SE 7.6; all books +0.8%, 100), Dec +15.7% (33). Fading the search loses (V2 four books -17.7%). Placed Dec plays
  18-21, about -19%. V2 edge 10+ -16.5% (30). Decide V2 vs MATCHUP_SOG in the weekly review; no change made. Fade rerun with 12-11: season
  plays -2.8%, fade -1.3 all / -1.9% four; week of 12-06 plays -14.5%, fade +17.2 / +16.9%.
  Fade 12-13 (operator 2026-12-14; 8r align now counted with the model, dyn and 8r apart): 22 plays 10-12, play -6.2%, fade +5.0 all /
  +9.8% four; week 12-07..12-13 play -13.0%, fade +13.9 / +13.9% (168); Dec play -9.9%, fade +9.5 / +10.3% (217); fade ahead 6 of 7 slates.
- Station plays by line x side across model changes, 2026-12-14 (operator: "didn't we start with sog overs and points under being strong?
  we corrected the models but didn't change the return?"; `tmp/roi/station_side_periods.py`, `station_side_dec.py`; model + 8r align,
  ROI at taken price). SOG 1.5 Over: Oct 2 -7.3% (93), Nov 1 +3.2% (140), Nov 2 +1.2% (80), Dec 1 -22.3% (52); 11-16..12-05 +2.0% (103)
  vs 12-06..12-13 -43.8% (29), all on V2 (production 11-15..12-12), so the drop came with no SOG model change. Points 0.5 Under: Oct
  -7.5 / -4.9%, Nov 1 +4.2% (59, first half under goals + assists), Nov 2 -13.7% (95), Dec 1 -21.0% (28); -15.0% before the 12-06
  TOTALS_PPU_3S_MRL switch vs -17.2% (19) after. The early-season strength was SOG Unders (Oct 2 +19.4%, 69) more than Points Unders.
  Points 0.5 Over improved after 12-06 (-20.1% to -4.9%, 81). Reading: the Points switch did not change the Under return; the SOG Over
  drop is on the same model, so look at what changed in those plays (selection, price, opponent) before another model change.
  - What changed in the SOG 1.5 Over plays (operator "Yes, check it"; `tmp/roi/sog_over_dec.py`; A = 11-01..12-05, B = 12-06..12-13).
    Placed: A 243 plays 147-96 (60.5%), B 29 plays 9-20 (31.0%); model p .652 / .639, price p .587 / .565, edge 6.6 / 7.4 pts
    (station No-Vig equals our fair), 89% / 93% Novig. Not price, edge or book. Profile shifted: plays per slate 7.6 / 4.8, d10 SOG/60
    7.13 / 6.39, d10 expected SOG 2.28 / 2.01, PP share .087 / .066, away 53% / 72%, back-to-back 14% / 21%. In A, away Overs
    were already -5.1% (130) vs home +11.7% (113); lower-volume shooters still +2.5% in A. Model as a whole held: all production
    SOG 1.5 rows with p_over >= .55 hit .662 vs .679 (A, 2,907) and .669 vs .669 (B, 668); league over rate .423 / .429. Four-book
    priced model Overs (p >= .55, no fee) by edge, A / B: 0-3 pts .610 -7.3% / .750 +15.6% (148); 3-6 .612 -0.2% / .548 -9.5% (84);
    6-10 .638 +11.1% / .475 -17.0% (59); 10+ .400 -24.8% (40) / 5 rows. Reading: in B the more the model disagreed with the books
    the worse it did, the reverse of A, and the search band (6-10) is where the plays come from; model calibration and league
    shooting did not move. Small B sample (8 slates). No rule proposed; 12-20 review checks whether it holds on MATCHUP_SOG (live
    from 12-13).
  - Points 0.5 Over vs Under on MATCHUP_SEASON (production from 12-10, scored back from 11-16; operator "is the new model doing
    better with over or under?"; `tmp/roi/points_side_new.py` on `points_shadow_roi.py` rows through 12-13, 1.5% fee, best price
    before the prediction, same player-games). Four books EV 5+: Over +10.1% (327, SE 6.2), win 51.7% vs model 51.5%, positive in all
    four full weeks; Under -0.7% (753), win 51.5% vs model 56.1%. EV 0+: Over +2.6% (857), Under 0.0% (1,531). Production of the day
    on the same games: Over +5.0% (344), Under -6.0% (1,169). The 12-13 slate alone was negative on both sides (Over -44.8%, 11).
    The model's Under probabilities still run about 4.6 pts high (the big-Under weakness); Overs are priced right. Bears on the
    pending Points Over 0.5 minimum EV 5 decision.
- Weekly review 2026-12-13 (week 12-06..12-12; scratch `tmp/roi/review_1213_*.py`, `books_lag.py`; ROI after a 1.5% fee, shadows 11-16..12-12,
  mostly scored back: MATCHUP_SOG live only from 12-09). Other operator decisions PENDING; proposals in the review register.
  - SOG Over 1.5 search, four / all books: V2 -2.1% (96) / -4.9% (117); MATCHUP_SOG +9.6% (72, SE 7.8) / -1.5% (104); E50 +9.8% (75) / +0.5%
    (102). V2-only plays -14.5% (36) four, -10.3% (37) all. SOG Under 1.5 search: V2 +7.0% (159), MATCHUP_SOG +6.9% (148), E50 +8.3% (148).
    MATCHUP_SOG minus V2 two-sided log loss x1000: 1.5 -0.75 [-1.66, +0.17], 2.5 -0.54 [-1.78, +0.83], 3.5 -1.17 [-2.82, +0.58]. Route A is not
    met (intervals reach zero, too little live time); a switch would be an operator decision outside the routes. Proposed: switch.
    Operator 2026-12-13: "Switch to matchup sog" - DONE, production from that day's next daily run (contract; promotion rules). SOG
    findings F1-F3 and F6-F8 were found on V2; read them on MATCHUP_SOG from the 12-20 review.
  - Points 0.5 Over: MATCHUP_SEASON EV 5+ four +9.9% (271), all +14.4% (396), four books positive in all four weeks; TGS_COMBINED EV 5+ -0.3%
    (484), A025 +3.2% (423), MRL +5.4% (278). Stay on MATCHUP_SEASON; EV 0-5 about -1.6% four, -4.6% all. Proposed minimum EV 5.
  - Taken vs skipped, four books: V2 SOG Over 1.5 December placed -16.1% (36), not placed +18.1% (14); Points Over 0.5 12-06..12-12 placed 70,
    not placed 158, placed did worse under both production models. SOG Under 1.5 placed +11.1% (33), not placed +5.9% (126).
  - P2.98 market moved 1+ against, Points 0.5 EV 0+ four books: toward.py's published-model rows -14.6% (362) vs -1.6% kept, but on
    MATCHUP_SEASON +2.3% (118) vs +2.5% (792) from 12-02. No skip. (toward.py's end-date text no longer matched build.py; ran as toward_1213.py.)
    P2.90 toward 3+ SOG December -7.8% all (63), -11.9% four (53): not holding.
  - Books: share of quotes 2%+ better than the other books' no-vig median, Oct 1-15 to Dec 1-12: Points 2.8 to 3.5%, SOG 5.0 to 5.1% (6.5% at the
    late-October high). Not marketwide: BetOnline 1.6 to 0.3%, Novig 15.9 to 30.0% (quoted two-sided, not checked for size or fee).
  - Novig gap between best bids, 11-22..27 to 12-05..12: SOG 2.5 7.5 to 3.5c, SOG 3.5 12.5 to 7.6c, SOG 1.5 3.5 to 2.5c, saves 4.5 to 2.0c, Points
    0.5 2.5 to 1.5c, goals 2.0 to 1.5c. Paper maker at 1c: SOG 2.5 Under to 12-03 +6.8% (241), from 12-04 -1.9% (187); SOG 1.5 Under -10.2% (646).
  - St. Louis Points 0.5: model 37.7%, market 41.8%, actual 47.7% (174). At the four books Overs +37.9% (50) to 11-29, -6.7% (44) since. No change.
  - Not done: half-point rebalancing replay (P2.65), ice-time-jump tally vs market (P2.123), MATCHUP_SEASON stingy-defense overshoot.

### P2.120 Input watch notes graded: which say skip or back (research, 2026-12-09)

- Operator 2026-12-09 (after 12-09's Luke Hughes Under lost with a role-up note): the notes "do not point to avoid or back the
  pick"; "Yes, grade the notes". Scratch `tmp/roi/watch_notes_market.py` (all two-sided lines) and
  `tmp/roi/watch_notes_grade.py` (station plays). Each note's favoured side graded on Points 0.5 and SOG 1.5 at the watch's own
  median no-vig price, latest run before 22:00 UTC each slate, 24 slates 11-12..12-08 (`line_market` starts 11-12); notes with
  no direction graded on the model's side. Won minus price in points (SE); no vig, so a real price needs about 2 more.
- Back (the note's side beat price):
  - SOG role up, model and market 5+ apart, model side: 362 lines +5.6 (2.5); Over 287 +6.3 (2.8). Today "information only".
  - Role up, model ahead of the market ("check news"), model side Points Over: 63 lines +17.0 (6.1).
  - NHL.com line move DOWN, Under: Points 188 lines +6.5 (3.5), SOG 151 +2.9 (4.0). (12-09 Cowan Over lost against one.)
  - Role down, model ahead, model side Points Under: 148 +5.4 (3.9).
  - Big gap the watch explains, model side, SOG: 127 lines about +6.6 both sides (Points Under -2.4).
  - Hot streak Over: 1,079 lines +2.2 (1.5), both lanes about +2.
  - Own team on a back-to-back, Points Under: 666 +2.7 (1.9).
- Skip (the note's side lost to price):
  - Opponent has regulars out, Points Over: 675 lines -3.5 (1.8); SOG +0.4.
  - Daily Faceoff PP move up, Over: 90 lines -5.0 (5.1).
- Nothing either way: facing a backup goalie (1,780 lines +0.4), own team regulars out (-0.9), role up with the model behind
  (Over +2.1; the removal-candidate rule on Points Unders stays, +$372 season), role down with the model behind, NHL.com line
  move up (Points Over -2.9, SOG Over +4.7), big gap no input explains (46 lines).
- Station plays (650 since 10-28) touched by notes are too few per note to grade apart; they point the same way where both
  exist (line move down: Overs 3-3 -10.6 pts).
- Next (operator decides): give the Highlights a side and record per note (back / skip / information), and fold the back and
  skip notes into the station read and the weekly review.
- Fixed 2026-12-10 (operator "Yes, fix it"): the watch read the capture's own Points model (2f0824cf) for its Points model
  figures, not production (MRL from 12-06, MATCHUP_SEASON on MRL from 12-10); e.g. Josi 12-10 showed 54.8% vs production 76.8%.
  It now reads `points_candidate_shadows.production_source`. Points notes that compare model and market (role up/down with the
  model ahead or behind, big Points gaps) for slates 12-06..12-10 used 2f0824cf; slates before 12-06 used the production model of
  the day. Notes without the model (line and PP moves, regulars out, hot streaks, back-to-backs) are unaffected. Open: re-grade
  those Points notes for 12-06..12-10 on production at the 12-13 review.

### P2.119 Weekly review register: findings, tests, shadows and backlog decisions (2026-12-06)

Operator 2026-12-06: "should we look at earlier findings next? find what try, keep, reject?", then "start and insert into
reviews. we'll check weekly and document decisions", with tests, shadows and backlog items listed so they are reviewed each week.
- Register: `backend/nhl/config/nhl_weekly_review_register_v1.json`. Findings carry lane, line, sides and EV bands; the weekly
  evaluation fills their numbers (market lines, best price before the prediction) in `docs/nhl/ev_band_weeks.md` (last week,
  current week, past 4 weeks) and, every fourth Sunday, `docs/nhl/ev_band_month.md` (month, season). Items list tests, shadows,
  trials and decisions due by backlog id; their detail stays in those items.
- Proposals 2026-12-06 (not decisions): F1 SOG 1.5 Under EV +10..+30 KEEP (four books +16.3% month,
  +14.9% season); F2 SOG 1.5 EV -10..0 (the 12-01 finding) REJECT (four -3.5% season, all -0.3%); F3 SOG 1.5 Over EV +20..+30 TRY
  as a skip (four -12.5%, 40); F4 Points 0.5 Under EV +20+ WATCH, model side (four -23.8%, 119); F5 Points 0.5 Over EV +10..+20
  WATCH (all +9.9%, four +4.4%); F6 SOG 2.5 Under EV 0..+10 WATCH (four +5.1%, 513); F7 SOG 3.5 Over EV -10..+10 TRY on paper
  (all +12.1%, four +4.9%); F8 SOG 2.5 Over EV +20..+30 WATCH (all +18.3%, 62).
- Decisions due now: none. P2.35 Puck Line: dropped 2026-12-06. P2.63 stacked plays: closed 2026-12-06, no rule.
- Operator 2026-12-06: tables by side, then EV; the week ending 2026-12-05 is the baseline and decisions start at the 12-13
  review, so every finding is PENDING and the proposals above sit in each finding's note.

### P2.118 Station Points Unders by game total (research only, 2026-12-04)

Operator 2026-12-04: passed on most Points Unders in games expected to score high ("I passed on nearly all of the games that
offered under after considering the scoring was likely going over, and it did"); "Yes, check it", then "Yes, fetch October".
- Data: station NHL Points bets 2026-10-01..12-03 (base history + saved dailies, P/L = Net P/L where exported), game lines from
  the morning captures (totals from about 10-26) and, for 10-01..11-01, Odds API history at 14:00 UTC
  (`fetch_nhl_historical_game_lines.py --season 2026 --from 2026-10-01 --to 2026-11-01`, 32 dates, 640 credits, same folder).
  Scratch: `tmp/station_unders_by_total.py`, `tmp/station_points_by_total.csv`. 540 of 567 bets matched.
- Points Unders (395, 216-179, -$312.25, -7.9%): game total 6.5: 203 bets, -$324.65 (-15.9%), negative in Oct (-17.0%, 110),
  Nov (-11.9%, 90) and Dec (0-3). Total 6.0 or less: 168 bets, about -$59. Team implied goals: November alone showed 3.3+
  losing (-18.2%, 60) vs under 3.3 (-1.7%, 90), but October reversed it (3.3+ +1.1%, 80; under 3.3 -17.7%, 142): did not repeat.
- Reading: the game total (6.5 games) is the split that held in both months; team implied goals did not. Not a rule; no filter
  changed.
- **PRE-REGISTERED 2026-12-04** (operator: "Yes, track the 6.5 unders test"): from the 2026-12-05 slate the operator skips
  Points Unders in games whose posted total (median line across books, morning capture) is 6.5 or more. Report:
  `backend/nhl/scripts/report_nhl_station_points_by_total.py` (test `backend/nhl/tests/test_report_nhl_station_points_by_total.py`)
  with each posted daily: Points Unders and Overs, baseline 10-01..12-04 vs test from 12-05, by total band; 6.5+ Unders placed
  anyway on their own line. Baseline on the posted line: Unders 6.0 or less 168 bets, -$58.66 (-3.5%); 6.5+ 211, -$315.67
  (-14.9%). Judged by Points Unders ROI from 12-05 against the baseline -7.9%, review 12-31 with the other tests.
  Limit: skipped plays leave no station record, so the test measures the record with the skip, not what the skipped plays did.
- **CLOSED 2026-12-14, did not hold up** (operator: "the 6.5 test did not hold up"; before the planned 12-31 review). The 6.5+ skip is
  dropped; no filter changed. Forward 12-05..12-13, placed Unders: 6.5+ 7-6, +$4.50 (+3.5%); 6.0 or less 2-5, -$32.37.
  Every priced Points 0.5 Under (MATCHUP_SEASON, 2+ books, 1.5% fee), 12-05..12-13, 6.5+ vs 6.0 or less: all Unders -4.3% (875) vs
  -5.1% (746) all books, -4.1% (597) vs -5.8% (483) four; EV 0+ +2.9% (367) vs -3.4% (252) all, +2.0% (259) vs -5.7% (174)
  four; current Under search +35.6% (48, SE 14.7) vs -26.1% (16) four. The same search 11-16..12-04 ran the other way: -14.1% (83) vs
  +23.6% (57). Scratch: `tmp/roi/u65.py`, `u65_read.py`.
- **FIXED 2026-12-14:** the report matched teams by name, and the station's "St. Louis Blues" differs from the odds feed's spelling, so Blues
  games fell in "no line". It now matches by team code; all 673 bets match. Corrected baseline to 12-04: 6.5+ 221 bets, -13.0%; 6.0 or less 176, -2.5%.

### P2.117 Automatic station upload (P3 NHL), 2026-12-04

Operator 2026-12-04: received a station Model Upload API token; asked "Command I start" or "Automatic", chose "Automatic".
- **DONE:** token stored by the operator as `8rain_Station_API_TOKEN` in `backend/.env`. Model list: P3 NHL is ID 588. Dry run of
  the 11:35 file through the API: 2,906 of 2,906 rows accepted, nothing changed.
- **DONE:** `backend/nhl/scripts/upload_nhl_8rain_station.py` (dry run, then strict upload; newest file only; guide retries) is
  step 04 of the scheduled daily; tests `backend/nhl/tests/test_upload_nhl_8rain_station.py`. Contract and command deck updated.
- **DONE 2026-12-05:** the first scheduled publish (05:45 run) failed: the dry run passed (8,210 of 8,210) but the real
  upload got HTTP 400 "Malformed upload: Too many parts". Cause: the documented `notes` field (a dry run with notes gets the same
  400; without it, 200). The script no longer sends notes (the test asserts it). Re-run by hand at 07:55 PT:
  `STATION_UPLOAD=PUBLISHED rows=8210 cache=refreshed games=12`. The scheduled run still showed READY, with
  `station_upload_warning`, as designed.
- **DONE 2026-12-05:** the 08:30 scheduled run published on its own (16:35 UTC, the 08:35 file; no warning). Closed.

### P2.116 Novig live maker, one line (operator-run, real money, 2026-12-03)

Operator 2026-12-03: "Instead of paper trading, let's set up a live trading" (after asking whether the paper results reflect what
we would provide). Answers to the setup questions:
- "Script you run": Claude never places orders or holds the trading key.
- "One line, $10 orders": $100 a day cap.

Line: SOG 2.5 Under. It is the only line positive in all three sources: the season replay (+4.0%, SE 3.2), the daily paper ledger
(+5.1%), and real Novig makers in the last three weeks (Under +8.3%, SE 4.8; `tmp/roi/maker_conditions.py`).

- Done:
  - `backend/nhl/scripts/novig_live_maker.py` and tests `test_novig_live_maker.py` (4 pass).
  - Contract "Novig live maker" and the README entry.
  - Paper-maker rules reused unchanged (`build_orders`, skip flags).
  - Dry run 2026-12-03 ~23:00 ET: 0 orders. Every game had started, so the 1-6h window was empty, as expected.
- Setup script added the same day: `setup_novig_maker_account.py`. Novig opens subaccounts only through the API, signed by the
  management key. The operator makes the trading keypair with OpenSSL 3, keeps the private half, and gives the script the public
  half. The script opens the subaccount, issues a `trading::read` key into `backend/.env`, and funds the subaccount on a typed
  amount and `yes`.
- Setup done 2026-12-03 (evening): subaccount `proppadia-maker-live` opened, read key in `backend/.env` (it lists the
  subaccount's orders; balance needs a wider scope), $100 fund transfer accepted by Novig (HTTP 202, `Requested`; `--check-transfer` 2026-12-04: Applied,
  confirmed). Fixes during setup: Novig's 202 treated as success, `--check-transfer`, key ID taken from copies with labels or
  typographic dashes, hidden key prompt that never echoes, pasted key read from its BEGIN/END block only. The trading key stays in
  a file at a location the operator confirmed (not in the repository).
- Proposed 2026-12-03, review with the operator 2026-12-04 ("the morning approve suggestion could work"): the operator is often
  away at 2 pm PT. Morning approval, later sending: one run about 9 am PT lists the day's games, the operator types `yes`, and the
  process stays running and sends each game's order when it is 1-6h away, priced from the book at send time (same skip flags and
  cap). Needs the Mac awake; stops for the day if interrupted, never sends twice. Morning-posted orders (7-10h resting) were
  rejected: untested and exposed to lineup and goalie news. Built 2026-12-04 (operator: "Now build the morning approval mode"):
  `--approve-day`, each game's orders at 4.5h before start (the paper maker's 12-03 posts: mean 4.6h, range 1.5-5.4h), one
  pricing try per game, cap and skip flags as before; simulated-day tests. Not yet run with real money.
- Noted 2026-12-04 (operator decision open): the cap fills earliest games first. 12-04 lists 15-18 SOG 2.5 markets per game at
  about $6 stake each, so the $100 cap is reached inside the first game or two and later games get no orders (true for the
  plain run too). Decided 2026-12-04 (operator: "spread evenly seems appropriate for first run"): each game gets $100 / the
  slate's games (12-04: $25, about 4 orders of the 15-18 markets per game, taken in Novig market-ID order).
- Open, in order:
  1. Optional `--paper` run to check signing and order acceptance on Novig's paper exchange (a paper key may differ from the
     live one).
  2. ~~The first live run~~ DONE 2026-12-04: `--approve-day`, 4 games, 15 orders all accepted (201), $85.70 posted of $100;
     sent 11:32/12:32/13:32/14:33 PT. Schaefer SOG 2.5 No (40.5%, fair Over 58.5%) filled and lost.
  3. ~~A reader for the subaccount's fills and settlements~~ DONE 2026-12-07: `--reconcile` (graded.csv per slate, summary.csv
     running totals). Backfill 12-04..12-07: 47 fills, 26-20-1, +$2.16 on $252.43 (+0.9%); 12-07 4-6, -$11.70, matching the
     operator's app screenshots. Found 2026-12-05: `GET /v3/portfolio/fills`
     works with the read key (`items`: fillId, orderId, qty, cost, taker, ts in ms; newest first). First pull, 36 orders sent
     12-04..12-05, 8 filled (10 fills): Schaefer 1.4 min after posting, Reinhart 0.4 and 2.2 min, the rest 44-249 min.
     Novig's book is public (`GET /v3/public/catalog/markets/{id}/book`, no signature; WebSocket `book` channel), shows no owner,
     and any trading key can take by API (IOC/FOK); no alerts feature is documented. So the fast star fills fit a watcher on
     the book, but two orders prove nothing; minutes-to-fill goes into item 4. It compares live fills with the paper ledger's
     same-market orders (fill rate, ROI): the paper ledger's accuracy for what we provide.
     Second pull 2026-12-05 afternoon (`tmp/novig_fill_timing.py`; query goes in the signature's raw_query): 56 orders, 20
     filled (25 fills). Within ~2 min: Reinhart, Schaefer, Kucherov (2.2 min) - three star shooters. Next fastest 12-31 min
     (Marchenko, Makar, Olofsson, Point); the rest 44-249 min, several in the last 10-20 min before puck drop (Suzuki 8.8,
     Tuch 11.4, Stamkos 15.6). Unfilled orders show CANCELED in the app: they expired at puck drop as designed.
     Operator 2026-12-05: star O2.5 still goes either way; no change for stars in general. Watch the quick star fills
     when the opponent is a bottom team - that is the case item 4 should split out.
     Kucherov 12-05: filled ($4.60, 2.2 min after posting) but did not play (absent from the TB-OTT box score; nhl.com
     projected lineups had him undisclosed). Settled later that night: $4.39 returned on $4.60 cost ($0.21 short of a
     full refund). Reason: Novig's Fair Value Settlement - a scratched player's prop settles at the market price in the 30 min
     before the news, not as a refund. Our Under paid 0.439/contract, so the pre-news Over was ~56.1% vs our 54% quote.
     The paper maker already settles voids at Novig's settled value (`settled_value`); its header note was stale, fixed.
     Paper ledger check 2026-12-05 (operator: scratches unlikely to settle in our favor, news leaks first): 272 void orders
     (57 players). All posted: settlement beat our price 187, worse 78 (mean +0.010/contract, the margin). Filled only: 49,
     23 better / 24 worse, -$0.47 total (mean -0.001) - fills erase the margin, so scratches run about break-even for us, not a
     source of edge. SOG Under, all posted: mean -0.013 (33). Small; recheck as voids build.
     Live vs paper fill check 2026-12-05/06 (`tmp/novig_fill_timing.py`): 64 live orders 12-04..12-05, every one with a paper
     order on the same market (SOG 2.5 Under, 1-pt margin). Filled: live 32 (50%), paper 26 (41%); agree on 58 of 64 (26 both,
     32 neither), live-only 6, paper-only 0. Contracts: live 31,020 vs paper 26,000 of 64,000. Live-only: Schaefer, Stamkos,
     Kucherov (live price 0.5-1 pt richer than paper's, since sent at a different time), Horvat, Nazar, Tuch (same price: paper
     counts equal-price takes as behind the queue). Paper is the floor it was built to be; its fills hold up in live.
  - Player choice in the live maker (operator 2026-12-06 "how are the players selected?"): no model; within a game, orders
    go in Novig market-ID order (UUIDv7 = market creation time) until the $25 share is used. Check of what that order means
    (`tmp/novig_market_open_order.py`, paper SOG 2.5 Under 1-pt, 11-22..12-05, 13 slates, 806 markets): markets Novig opens
    in a game's first batch (<1 min) vs later: fair Over 0.428 vs 0.346 (bigger shooters first), Over hit 0.393 vs 0.338
    (market Over rich by 3.4 pts vs 0.8), spread 2.4 vs 3.2 pts, fill rate 39% vs 30%, filled ROI +13.2% (165) vs -2.5% (115).
    By open rank 1-4 / 5-8 / 9+: filled ROI +9.8% (166) / +7.7% (89) / -17.2% (25). About 1.4 SE; lean: the arbitrary order
    happens to favor us. Any model-based player choice must beat this, not random.
     Our watch flags do not read nhl.com projected lineups - consider them as a pre-send scratch check.
  - Balance read 2026-12-05 (operator: "I want verification"): `--balance` reads `GET /v3/account/subaccounts/{keyId}/balance`
    and `GET /v3/account/positions` with the subaccount's read key (the earlier "balance needs a wider scope" was a different
    route). First read: $106.27, 0 open positions (= $100 funded + 12-04's +$6.27). Novig documents one balance figure, not
    split into free and held by resting orders; unchecked how resting orders change it.
  - Cap changed 2026-12-05 (operator: "Move 200, make it $25 per game"): `PER_GAME_USD` = $25, day cap = $25 x games (12-05:
    $300 for 12 games, about 4 orders per game). Funding: the operator tops up $200 with `setup_novig_maker_account.py --fund`
    (balance before: $106.27). An order Novig refuses (e.g. short of funds) is logged and the run goes on.
    Checked 2026-12-05 ~08:30 PT: `--balance` $306.27 with five orders ($26.65) resting and no fills, so the balance figure
    does not hold back resting orders.
  - `--defund` added 2026-12-05 (operator asked how money comes back out; "go ahead and add to memory or script"): Novig's
    transfer has two directions, `fund` and `defund` (docs.novig.com/api/subaccounts/funding.md), management key only. The docs
    don't say whether money in resting orders can be defunded, and document no way to close a subaccount. Not run.
  - Fixed 2026-12-05 (operator: "only getting one order per game"): after a restart `--approve-day` counted any game with an
    order in the ledger as done, so the five early games sent at $8.33 kept one order each. A game now counts as done only once
    its $25 is used (or it was priced in this run); a restart tops it up. Test `test_restart_tops_up_games_sent_under_a_smaller_share`.
  4. Deferred (operator 2026-12-04, "after I get a feel for this a study might help"): are fills picked off? Schaefer (a top
     shooter vs the team last in shots allowed) was "the 2 second no brainer" Over, yet our No was posted and taken. Once
     fills build up: grade filled vs unfilled orders, and filled orders by shooter quality x opponent shots allowed, against the
     model's own fair. Also offered, not decided: let the operator strike players in the morning approval before `yes`.
     - Result 2026-12-08 (operator after 12-08 went 4-14: "are we being sniped?"). Live orders 12-04..12-08 with a result
       (graded.csv; 12-08 from NHL play-by-play shots + Novig fills, read keys; scratch `tmp/roi/maker_fill_select.pkl`):
       unfilled 77 won 67.5% at price .569 (+10.6 pts, SE 5.3); filled 63 won 46.0% at .540 (-8.0 pts, SE 6.1), Stuetzle (filled,
       3 SOG, lost) not name-matched. Gap 18.6 points, about 2.3 SE. Filled below price on 4 of 5 slates (12-08: 3 of 17 won at
       .521). Fill timing (median 103 min before puck drop): 0-30 min before -14.2 pts (15), 30-90 -3.7 (16), 90+ -7.2 (32): not
       only late news. Reading: our posted Unders are taken mostly when the taker is right; the orders nobody takes win. Not yet
       done: by shooter x opponent, the markout (price after fill), and the paper maker's fill rule against this (paper assumes
       fills that live does not get). No setting changed.
     - Follow-up same day (operator "Yes, run them"; scratch `tmp/roi/live_maker_markout.py`, rows
       `tmp/roi/live_maker_markout_rows.csv`). Markout on live fills with a Novig fair before the fill (40 of 74 fill events;
       taker trades collected through 12-07, so 12-08 has none yet), reusing `research_nhl_novig_markouts.Fair`: our price
       +1.01 cents under Novig fair at the fill, then -0.51 c at 30 min and -0.64 c by puck drop (SE 0.10 / 0.17). The Novig
       price barely moves; takers' information is not showing up in Novig's own price.
     - Which fills lose (filled won vs price; unfilled won vs price): high shooters (Under < .50) 27.8% vs .436 / 60.0% vs .439
       (38 orders); others 53.3% vs .582 / 70.2% vs .615 (102). Model against the Under (model_edge <= 0): 38.1% vs .549 /
       82.1% vs .565 (49); model for the Under: 50.0% vs .536 / 59.2% vs .572 (91). Opponent shots allowed (115 matched): no
       pattern (fewer 41.4% vs .534; more 53.8% vs .548). Lean: fills the model disagrees with carry most of the loss (about 21
       fills at -17 pts vs about 42 at -3.6); posting only model-for Unders is the candidate rule. Not applied; operator decides.
     - Applied 2026-12-08 (operator: "the takers are scooping everything that is like ours ... yes, remove the orders that will
       lose"): live-only skips `model against Under` and `high shooter vs weak D` (contract "Novig live maker"). Replay on sent
       orders 12-04..12-08: kept 80 orders, 38 fills, 52.6% won at .545, -$8.54 on $205; removed 49 model-against (21 fills,
       38.1% at .549, -$35.64) and 11 high-shooter-vs-weak-D (4 fills, 25.0% at .451, -$12.13). 12-08 alone still lost on kept
       fills (-$33.29; 10 fills, 2 won). Tests: `test_live_skips_*`, `test_opponent_shots_allowed_reads_the_latest_run_before_now`.
     - Other books vs Novig (operator 2026-12-08: "do we find books are sharper? ... test it"; scratch
       `tmp/roi/maker_vs_books.py`). Each order's no-vig P(Under 2.5) from the last odds snapshot before send (median 12 books,
       snapshot median 118 min old; Pinnacle on 96 of 138) vs Novig's (maker price + 1 pt). Books are not sharper: log loss on
       the outcome Novig 0.6542, book median 0.6622, Pinnacle 0.7061 vs Novig 0.7097 on its rows. But takers fill where books
       lean Over vs Novig (fill rate 52.9% vs 38%), and those fills lose: within the orders the new skips keep, books lean Over
       24 fills 45.8% at .565, -$25.44 (unfilled 73.3%); books not Over 14 fills 64.3% at .511, +$16.90. Candidate third skip:
       books' median lean Over by more than half a point at send (about 3 fills a day left). Not applied; operator decides.
     - Applied 2026-12-08 (operator "Yes, add it"): skip `books lean Over`, reading each player's own latest snapshot (late
       snapshots hold only some games; a single latest snapshot missed 35 of 138 orders). Replay of all three skips on sent
       orders 12-04..12-08 (rules applied in order): kept 42 orders, 15 fills, 60.0% won at .510, +$11.94; books lean Over 38
       (23 fills, 47.8% at .568, -$20.49); high shooter vs weak D 11 (4 fills, -$12.13); model against 49 (21 fills, -$35.64).
       12-08 kept: 4 fills, 0 won, -$21.05. Contribution tracking added at the operator's request: `skipped.csv`,
       `skipped_graded.csv`, `rules.csv` (contract "Novig live maker").
     - SOG matchup bend (operator 2026-12-09: "there is learning from more data. yes build it"; script
       `backend/nhl/scripts/research_nhl_sog_matchup_bend.py`, report `artifacts/analysis/nhl/sog_matchup_bend_2026-12-09/report.md`).
       Every regular-season player-game 2023-24 on; opponent shots allowed (F) and own team shots for (G) per game, this season
       before the date + K=40 games of last season; player baseline + K=20 games of last season. Hockey's opponent bend is large
       and steady: b +0.78 (2024), +0.86 (2025), +0.77 (2026 to date); V2 bends +0.42 / +0.43, about half. Own team c -0.13 to
       +0.03. MATCHUP_SOG (V2 x F^gap x G^gap, gaps relearned daily from this season, shrunk to last season's, N0 3000): log loss
       vs V2 x1000 -0.03 (0.13) 2025-10..12, -0.86 (0.19) 2026-01..04, -0.20 (0.27) 2026-10..11-30; vs loosest-fifth opponents
       this season actual 1.059, V2 1.006, arm 1.038 of baseline (stingiest .912 / .920 / .889, overshoots). Screen on all 6,872
       two-sided SOG 2.5 lines 2026-10..11-30 (median no-vig, last snapshot before puck drop): the market already prices the
       matchup (Under .659 vs stingiest fifth, .633 vs loosest) and Unders beat price in every fifth (+1.6 to +0.5, SE 1.2);
       Unders either model prices below the market still won +0.6 (V2) / +1.0 (arm) over price. Reading: V2 under-reacts to
       the opponent by half (a model fix, candidate shadow), but the market does not, so a matchup screen does not separate the
       losing Unders; the live losses are in which orders takers pick (P2.116 fill study), not in a public mispricing.
     - Shadow MATCHUP_SOG added 2026-12-09 (operator: "frustrating as it is because I've repeated matchup and each time have
       been shown that it does not matter. add the shadow."): `backend/nhl/sog_matchup_shadow.py`, opponent only (PRIOR_B 0.82,
       SD 0.05, MODEL_B 0.43), on every run from 11-16 (68 runs scored after the fact on 12-09; this season's bend 0.76). Grades
       11-16..12-08 (21 slates, scored after the fact): log loss vs V2 x1000, all player-games 1.5 -0.48, 2.5 -0.16; two-sided
       lines 1.5 0.6665 vs V2 0.6673 (market 0.6642), 2.5 0.6304 vs 0.6311 (market 0.6264); four books EV 0+ ROI 1.5 +2.0% (V2
       +2.1%, 1,515 / 1,497), 2.5 -3.6% (V2 -6.7%). 12-08 alone: two-sided 1.5 -4.3, 2.5 -5.5 vs V2. Why earlier tests said
       matchup did not matter: they asked whether it beat the market or earned ROI (P2.84 player-vs-team history; the opponent's
       last-10 shots allowed already in V2); none measured whether V2 bends as much as games do. It does not (half).
       Promotion bootstrap 2026-12-09 (paired, 5,000 slate resamples, vs V2, 11-16..12-08): log loss x1000 all player-games
       1.5 -0.48 [-1.21, +0.22], 2.5 -0.16 [-0.83, +0.62], 3.5 -0.14 [-0.79, +0.59]; two-sided 1.5 -0.75 [-1.83, +0.29], 2.5
       -0.67, 3.5 -1.09. Better at every line, no interval clear of zero.
       Why it is not close (2026-12-10, `tmp/roi/sog_matchup_why.py`): the change is small, not wrong. SOG shifts V2 by 1.9%
       on average (middle half within +/-1.5%) vs 3.2% for Points: teams' shots allowed spread less (0.84-1.13 vs 0.82-1.32)
       and V2 already carries about half the bend (0.43 of 0.81). Results back the full size (Poisson slope of actual on the
       shift +1.19, SE 0.44; Points +1.79, SE 0.42). The larger SOG miss is volume, which the matchup leaves alone: V2 2.5+
       expected SOG actual/V2 0.912 (475 player-games, about 3 SE), under 1.3 actual/V2 1.026 (2,868).
       What makes V2's top end too high (2026-12-10, `tmp/roi/sog_v2_spread.py`, live 11-16..12-09, 6,022): the overshoot is
       only at V2 2.5+ (2.5-3.0: V2 2.70 vs actual 2.53; 3.0+: 3.31 vs 2.89); below 2.5 V2 is on. Not hot streaks: inside
       2.5+, players at or below their season rate overshoot too (0.92). It follows this-season rates, which run high at the
       top (season rate alone 3.52, formula 3.45 vs actual 2.89); the 180-game shrunk rate is nearly right (3.14; slope of
       actual on it 0.96 vs V2 0.90). Tail shape is fine once the mean is lowered (V2 2.5+ at 0.91 x V2: 4+ 0.281 vs observed
       0.292), so the earlier "tails too generous" finding is this level overshoot, not the Poisson shape.
       Correction: `shrunk_lambda_180` is the last-20-game rate shrunk with 180 minutes of league prior, not a 180-game rate.
       Longer shots/60 range (2026-12-10, `tmp/roi/sog_v2_long_range.py`, out of sample by week, 6,009 rows): V2 has 5/10/20
       games, this season and last season apart, nothing pooled across seasons. This+last season pooled (last weighted 82
       games) carries weight V2 lacks (+0.24, SE 0.08; 20-game rate adds nothing, -0.04); alone it gains little (log loss x1000
       1.5 -0.29, 2.5 -0.61) and leaves the 2.5+ overshoot (0.90). Shrinking V2 toward the slate mean (V2^0.92, SE 0.03) fixes
       most of the top: 2.5+ rows 2.5 line -7.7, actual/pred 0.948. Both together best: all rows 1.5 -0.76, 2.5 -1.97, 3.5 -1.32;
       2.5+ rows -6.7 / -8.5 / -5.3. In-window only (4 weeks); a shadow would test it live.
       Pull vs shooters who are that good (`tmp/roi/sog_v2_pull_established.py`, V2 2.5+): last season at/above V2 (292) actual/V2
       0.939, after the pull 0.984; last season a bit below (181) 0.874 -> 0.915; well below (13) 0.767 -> 0.800. The pull does
       not hurt established shooters on average; it under-corrects those high only this season. 18 players averaging V2 3.0+:
       7 at 1.03-1.10 of V2 (the pull would sit about 5% under them), the rest 0.48-0.98. Points to a pull sized by agreement
       with last season, not one fixed amount.
       Past seasons (`tmp/roi/sog_past_high_shooters.py`, V2 training frame 2024-25 and 2025-26; V2 not scored there because it
       was fitted on those rows; season-to-date expected 2.5+): games 10-30, actual / season rate by last season vs this:
       well below 0.769 / 0.823, a bit below 0.854 / 0.872, at/above 0.954 / 1.029 (491-888 player-games per cell). Gap
       narrows later (games 31-55: 0.83-0.91 vs 1.01). Players (8+ games): held their rate 11% (well below, 54), 26% (a bit
       below, 54), 35% (at/above, 71). Same pattern both seasons: size the pull by agreement and by games played.
       SOG shadows combined (2026-12-10, operator "if combined do those shadows close more than standing alone?";
       `tmp/roi/sog_shadows_combined.py`; 6,009 live rows 11-16..12-09; weights fit on the other weeks, scored on the held-out
       week): share of V2's gap to the market closed on two-sided lines 1.5 / 2.5 / 3.5 - best single arm SOG_MEM_ROLE 75% /
       45% / 25%; four arms combined 70% / 58% / 103%; four arms + top-end pull + two-season range 118% / 122% / 168% (model
       minus market x1000 -0.44 / -1.00 / -2.40). Slate bootstrap vs V2: 1.5 -2.89 [-6.52, +0.32], 2.5 -5.66 [-8.53, -2.74],
       3.5 -5.93 [-9.81, -1.96]; vs market every interval spans zero. Weights: MEM_ROLE 0.61, PPU -0.67, TOT_PPU 0.68,
       MATCHUP 1.16, pull -0.08, range 0.25. Four weeks only; weights shift as weeks are added.
       Held-out check (operator "demonstrate why it should be considered"; `tmp/roi/sog_combined_holdout.py`): weights fit
       once on 11-16..12-09, frozen, scored on 10-25..11-15 (22 slates, 5,280 rows; retrospective arms, V2 rescored;
       MATCHUP_SOG scored to tmp/roi/matchup_retro). It does not hold: all together vs V2 x1000 two-sided 1.5 +0.91
       [-2.71, +4.00], 2.5 +0.76, 3.5 +2.74 (worse); pull + range worse at 1.5 and 2.5 (early season, few games); four arms
       combined -0.09 / -0.62 / -0.39, about SOG_MEM_ROLE alone (-0.07 / -0.94 / -0.71). The 11-16..12-09 gain was largely fit
       to that window. Past seasons cannot test the whole: V2 is fitted on 2024-25 and 2025-26 and the arms need captured
       daily inputs. Not run as a shadow.
       SOG_MEM_ROLE at 2.5 (operator 2026-12-10 "if mem role improves 2.5 let's look there again"; `tmp/roi/sog_memrole_25.py`,
       `tmp/roi/maker_memrole_replay.py`): two-sided 2.5 log loss x1000 vs V2 -1.68 [-5.63, +1.89] (10-25..11-15, 1,725) and
       -2.09 [-5.11, +0.71] (11-16..12-09, 2,077): better in both windows, closing about 40% of V2's gap to the market; neither
       interval clears zero alone. ROI at the best 1 pm price, all books, EV 0+, both windows: Overs MEM_ROLE -3.4% (1,111) vs
       V2 -6.5% (1,177); Unders +2.1% (1,047) vs +2.1% (1,004). Novig 2.5 Unders 12-04..12-09 (177 orders, sent and skipped,
       graded on outcome): upload against / MEM_ROLE for 27 won 74.1% at .559; upload for / MEM_ROLE against 12 won 50.0% at
       .594; agree-for 104 won 57.7% at .560; agree-against 34 won 58.8% at .576. Fills in the disagreement cells 5 and 7.
     - Live test from 2026-12-10 (operator: "I would rather live test. it's there that results are meaningful. before sending
       orders a review list is wanted for decision purposes"; chose "Replace in the rule" and "Per game at send"):
       SOG_MEM_ROLE's Under chance decides the against-the-Under skip (`MEM_ROLE against Under`; upload model only where
       MEM_ROLE has no figure); each game's review list (both model views, skips with reasons) waits for yes / no / drop at
       send time, declines logged as `operator declined`, answers 10+ min late re-price. MEM_ROLE columns on orders, skips and
       ledger. Contract "Novig live maker", README, cheat sheet. 12-09 replay: Finnie (upload -0.3 pts, MEM_ROLE +3.4) sent;
       Gritsyuk and Cagnoni moved to the MEM_ROLE skip. Judge at the weekly reviews by `rules.csv` groups.
     - Would skipped orders have filled? (2026-12-10, operator "yes, run"; `tmp/roi/skip_would_fill.py`). Novig's public daily
       trade file (every exchange trade, TAKER and MAKER rows; qty = dollars of payout, our order = 10; a taker trade can sweep
       several maker prices, so maker rows are used): an order counts as filled when other makers' Under bids at or below its
       price were filled while it would have rested (send to puck drop), our own filled payout removed. Check on 145 sent
       orders: 92.4% agree with Novig's actual fills (caught 64 of 68; 7 false fills); proxy P/L -$61.16 vs actual -$62.15.
       Skipped 12-09 (34 orders): 18 would have filled, P/L +$29.39 (model against 8 fills 87.5% won +$17.39; high-volume 5,
       +$7.55; books lean Over 4, +$2.53; gap 1, +$1.92). One slate; skipped.csv starts 12-09. Can run each reconcile.
     - Every saved day (2026-12-10, operator "is this something that can be tested for each saved day?";
       `tmp/roi/skip_replay_days.py`): the paper maker's SOG 2.5 Under orders at 1 point (its paper fills not used), 11-22..12-09,
       17 slates, 1,058 orders; rules in live order with inputs as of posting; fills estimated from Novig's public trades.
       No rules: 474 would fill, est P/L +$36.94. 12-08 rule set, est P/L of what each removed: model against Under 202 fills
       62.9% won +$79.90, high-volume 105 fills +$34.99, books lean Over 121 fills -$60.25, gap -$0.97; kept 36 fills -$16.73.
       12-10 rule set: MEM_ROLE against Under 174 fills 64.9% won +$107.40, high-volume +$10.05, books lean Over -$72.78; kept
       34 fills -$6.76. Over these days the against-the-Under skip (either model) removed winning fills; books lean Over is the
       one rule that removed losers. Rules were chosen on live fills 12-04..12-08; this replay is broader. Operator decides.
     - Every combination (`tmp/roi/skip_combos.py`, same orders and fill estimate, each rule's condition on its own, gap flag
       always on): best is books lean Over alone, est +$64.10 on 136 fills (58.1% won; 11-22..11-30 +$18.46, 12-01..12-09
       +$45.64; 11 days up, 6 down); no rules +$37.91 (464 fills; +$88.00 then -$50.08); current live set (MEM_ROLE against,
       high-volume, weak D, books) -$6.76 on 34 fills; any set with high-volume and no against rule -$19.86 to -$55.34.
     - Switched 2026-12-10 (operator "Yes, switch"): live rules on = books lean Over only (`LIVE_RULES_ON`), with the paper
       flag; the against-the-Under (upload and MEM_ROLE), high-volume and weak-D rules stay in code, skip nothing; their inputs
       now also in the order ledger (`opp_sa`, `books_p_under`, `v2_expected_sog`). Per-game review list unchanged. Check at
       the weekly reviews with the would-fill estimate (`tmp/roi/skip_would_fill.py`, `tmp/roi/skip_combos.py`).
     - Reverse books lean Over? (2026-12-14, operator "look deeper into skipped by the rules. is this something that should be
       reversed?"; `tmp/roi/lean_reverse.py`, `lean_reverse2.py`, `lean_reverse3.py`). **Evidence says keep it; not changed.** Live skips
       12-09..12-13 (206 settled) won 70.4% at .655, +$100.70 if all filled, but by the trade-tape fill estimate 46 would have filled,
       won 54.3% at .628, est -$33.80 (-14.4%); the 160 that would not won 75.0% at .663. Estimate on the same days' sent orders:
       92.5% agree, caught 75% of fills, est +$6.55 vs actual +$3.65. After the replay that chose the rule (12-10 on): 42 fills, est
       -$36.30 (-16.9%, 95% [-39, +6]). Replay 11-22..12-08, rule on its own: lean Over 316 fills -$9.30 (-0.5%) vs kept 124 fills
       +$36.20 (+5.8%), so the rule frees cap room more than it avoids losses (the -$72.78 above was after other rules had taken
       orders). $25 game cap: skipped stakes $1,349, room in those games $158. Splits by upload model and MEM_ROLE flipped
       between the periods. Leads, seen after the split: lean over 3 points +5.2% (129 est fills, [-7, +17]) vs 3 or less -6.9%
       (233); taking these Unders at the best quoted price, before fees, all books +4.4% (436) then +5.5% (202, SE 5.5), four
       books +1.3% then +4.2%.
     - Raise the $25 game cap? (2026-12-14, operator "would raising the cap help?"; `tmp/roi/cap_test.py`). **No; not changed.** Paper order
       list 11-22..12-13 (21 slates, 153 games; 11-26 has no file), books lean Over on, live pick order, trade-tape fills: cap $25
       140 fills +$42.50 (+6.3%, 95% [-13, +24]); $50 176 fills +$41.30; $75 185 fills +$36.40; none 186 fills +$37.50. Orders past the
       first $25 fill less (36 of 229 at $25-50, 10 of 147 above, vs 140 of 491) at higher prices and add -$1.20 and about
       -$3.80; $25-50 by period +$9.70, +$3.80, -$14.70. The cap fills in market-ID order, which takes cheaper Unders first (.564
       vs .694); random order at $25 gives +$26 (5-95%: -$11 to +$62).
     - Which orders get the $25? (2026-12-14, operator "test order"; `tmp/roi/order_test.py`). **No change.** Same orders and fill estimate
       as the cap test; the cap binds in 81 of 153 games. Bar set first: beat market-ID order in all three periods and 95% of 1,000
       random orders. None of 13 rules passed. Market ID (now) +$42.50, 77th percentile of random (median +$25, 5-95% -$17 to +$64).
       Best: cheapest Under first +$57.60 (91st; vs now +$15, 95% [-42, +72]; ahead in the first two periods, -$1.50 vs +$26.00 in 12-10..12-13), most expected
       SOG first +$54.90, books most Under first +$51.50 (books figure on 46% of orders). Best model edge first was among the worst:
       MEM_ROLE +$1.90, upload +$3.40, average of both -$1.10. Seen after: fills by price third +22.3% / +9.5% / -12.4% (cheap to dear),
       but live fills under .50 are -20% (29), so no price rule.
     - Review list by game (2026-12-10, operator after the first large-slate list: "not separated by game, team ... how are
       selections executed?", "next group by game"): per game header (teams, start, $ of $25), numbered orders with team
       codes ("both against" marked), skipped orders and reasons, orders over the game cap (unnumbered). Numbers run in list
       order. Open questions: books lean Over is mostly Courtside/ProphetX for players other books do not quote (~115 of 169
       on 12-10); the replay did not split that.
     - Live fills by matchup (operator 2026-12-09: "lines are fairly stable once published ... knowledge in most cases, and we
       are circling that with competitive stat comparisons at player and team level. run on makers fills."; scratch
       `tmp/roi/maker_fills_matchup.py`). 140 live orders 12-04..12-08, each on the last MATCHUP_SOG run before it was sent.
       Team level does not separate the fills: mean opponent factor filled losers 1.020, filled winners 1.008, unfilled 1.016;
       stingy / average / loose opponents filled won minus price -2.1 / -19.9 / -2.8 pts. Player level does: Unders on players V2
       expects 2.3+ SOG, 42 fills won 33.3% at .501, -$76.26 (stingy D 3 of 10); everyone else 21 fills won 71.4% at .619,
       +$19.95 (cutoff 2.0 / 2.2 / 2.5: -$73.06 / -$76.51 / -$50.56). V2 and MATCHUP_SOG agree on 130 of 140 orders; flagged
       fills -16.8 pts under both. The current skips already remove 61 of the 82 high-shooter orders (32 fills, -$76.81); the
       21 kept (10 fills) came out +$0.54. Unfilled orders beat price in every group (+8 to +16). Cutoff chosen after seeing
       these fills. Applied 2026-12-09 (operator "Yes, add the rule"): live skip `high-volume shooter` (V2 2.3+ SOG, any
       opponent), after `model against Under`. Replay with all rules in order (in-sample, cutoff chosen on these fills): model
       against 21 fills -$35.64; high-volume 25 fills won 40.0% at .488, -$27.37; books lean Over 12 fills -$4.70 (was 23,
       -$20.49); high shooter vs weak D now catches none (high-volume comes first); kept 21 orders, 5 fills won 4 at .572,
       +$11.40 (about one fill a day). Unfilled high-volume orders ran -4.9 pts under price, so the rule gives up little.
     - Drop candidates by the player's own over-2.5 rate (2026-12-12, operator: "create a list of drop candidates ... o2.5 more than
       67% but that's a guess"). Rate = this season's games before the slate, 10+ games; scratch `tmp/roi/sog25_drop_candidates.py`,
       `sog25_drop_gap.py`, `sog25_drop_rule.py`. 67%+: best-price Under ROI -2.7% all / -11.0% four books (237 / 203 lines; won
       41.8% vs 40.7% fair, so priced in); live 6 fills 2-4, -$5.40; paper 22 fills +$46.3. Live losses sit at 35-55%: 50 fills, -$71.9.
       Cut chosen after seeing these results: rate 50%+ and 10+ pts above the price's over chance: live 12 fills 4-8, -$21.9 (-36%);
       all books -3.2% (445 lines) vs +6.5% for 50%+ shooters priced closer; four books -7.8% vs +1.5%. Paper fills disagree
       (61 fills, +$54.3). A player's Under ROI before 11-10 did not carry to after (corr -0.07, 89 players), so the list is a review aid.
       No live rule added.
       Carried back unchanged (2026-12-12, operator "how far back can we go?"; `tmp/roi/sog25_drop_history.py`): **the cut does not hold.**
       Trade-tape replay 1 pt, posted 4.5h out, games 09-29..12-11 (10+ games played): flagged 181 fills +3.9% (SE 6.8), other 50%+
       shooters 161 fills +17.9% (7.2), under 50% 429 fills -5.4% (3.5). 2025-26 book prices (`odds_history`, 2025-10-07..2026-04-16,
       12,742 lines), best-price Under ROI: flagged -1.8% (3.8), other 50%+ -1.6% (2.9), under 50% -6.0% (0.7); 67%+ -0.6%. Shooter
       Unders were the better side of the book in both; the live 4-8 is the exception. No SOG prices on disk before 2025-10-07.
       Skip-list methods (2026-12-12, operator: "whatever is the best approach to generate a skip list because they are proven to
       convert o2.5 more often"; `tmp/roi/sog25_skip_methods.py`). Bar set first: skipped Unders worse than kept in 2025-26 prices,
       2026-27 prices and replay fills. Eleven pregame definitions (season / last-10 / last-5 over rate, shots average, rate above
       price, both seasons, record against the price): **none pass**. Beating the price does not repeat: half to half -0.01 (197
       players) and -0.04 (89), last season to this -0.07 (153); last season's top fifth +12.0 pts, then -0.4. Found after the table:
       players at 35-50% whose rate is 10+ above the price, best-price Under -14.4% (647 lines, every month negative) and -8.4% (237, SE
       4.3); almost never a maker order (6 replay fills, 2 live), so a lead for station SOG 2.5 Unders, not a maker skip.
       Pick-off score (2026-12-12, operator: "a list that simulates adverse selection of our generated orders"; `tmp/roi/sog25_pickoff.py`).
       Trade-tape replay orders (1 pt, 4.5h out, 1,714 orders, 771 fills, 10-19..12-11); 12 inputs known at posting (price, books / V2 /
       player-rate gap, taker flow and drift at 2.5 and 1.5, staleness, opponent SA, last 10) fit to the closing markout, each week scored
       from earlier slates only. Bar: worst fifth worse on markout, worse and negative on ROI, same direction live. **Fails on ROI.** Ridge
       worst fifth (148 fills) markout -0.22c vs +0.25c for the rest (about 3 SE), ROI +7.9% vs +0.5%; trees -0.11c vs +0.22c, +6.0% vs +1.1%.
       Live worst fifth: ridge 20 fills -22.0% vs -10.4%; trees -4.4% vs -16.4%. Player markout repeats weakly (+0.16, 63 players), P/L does not
       (-0.30), fill rate does (+0.30). Live result gap is large: filled won -6.3 pts vs price (84), unfilled +7.4 (118); replay +0.8 vs
       +1.5. Live fills' closing markout is +0.39c, so price moves do not explain the live loss.
       Taker's side (2026-12-12, operator: take Over 2.5 on the regular shooters as soon as a make shows; `tmp/roi/sog25_taker_bot.py`,
       Novig tape 10-19..12-11, before fees, 10+ games played). First Over take per market, flat: all -3.2% (SE 2.2, 2,946), rate 50%+
       -4.0% (3.1, 996), 60%+ -8.8% (5.0, 451), 67%+ -6.9% (6.2, 240), last 10 at 60%+ -6.8% (4.0); 50%+ negative in Oct, Nov and Dec.
       Dollar-weighted Over takes 8h+ out -5.5% (4.3), on 50%+ shooters -11.1% (6.6); Under takes +1.3% (2.9). Live fills by minutes to
       first fill: under 5 min 7-3 +$11.5; 5-30 min 5-11 -$40.3; 30-120 12-12 -$15.3; 2h+ 17-17 -$16.0. Last 30 min before start 7-13 -$41.5.
       Cancel before puck drop (2026-12-12, operator: "Yes, check canceling 30 minutes before"; `tmp/roi/sog25_cancel_early.py`). Bar set
       first: fills given up lose in the replay, in both season halves, and live. **Passes at 30 min** for SOG 2.5 Under. Replay 2,441 orders
       09-29..12-11, 1 pt, 4.5h out, $10: to puck drop 1,200 fills +1.3% (SE 2.9, +$80); cancel at 30 min 1,008 fills +5.4% (3.0, +$283);
       given up 210 fills, -19.6% (6.1), halves -31.4% (7.5) / -8.2% (8.8). 15 / 60 / 120 min kept +3.5 / +5.4 / +3.4%. Live (first fill;
       13 of 84 filled in parts): last 30 min 7-13 -$41.5, earlier 34-30 -$18.6. The live split prompted the test; the replay is the check.
       Other lines given up at 30 min: SOG 1.5 Under -5.2% (7.6), Points 0.5 Under -6.7% (10.5). Applied 2026-12-12 (operator "Yes,
       30 minutes"): live order `ttl` = puck drop minus 30 min, for orders sent after the maker is restarted; paper maker unchanged.
       Late fills matched to lineup changes (2026-12-12, operator request; `tmp/roi/sog25_late_lineup.py`; NHL.com lineups from 11-06, Daily
       Faceoff from 11-22, against who dressed): **lineup changes do not explain them.** A teammate projected at posting did not dress: live
       late fills 45%, earlier 55%, unfilled 45%; replay 34 / 39 / 32%. Late fills lose without a change too (live 3-8, -$32.5; replay
       -5.5%, 67 fills). Own line or PP unit changed after posting: 0 of 20 live late fills, 1 of 102 in the replay. All season, a 17+ min
       regular missing since the last game: late share 13% vs 12% earlier; late ROI -28.0% (28) with, -17.8% (181) without. Live with one
       missing 0-5, -$26.0. Limit: captures stop about 17:30 ET, so warmup line changes are unseen. The 30-min cutoff now rests on
       results alone.
       Against the 11-26 timing study, which found no cancel time that helps (operator recalled it 2026-12-12; `tmp/roi/sog25_cancel_reconcile.py`):
       both hold. That study pooled every market and both sides; pooled today the last 30 min is still -2.1% (SE 3.7). SOG 2.5 Under alone
       gives up losing fills in all six setups (posted 3 / 4.5 / 6h, $10 / $100: -7.2% to -20.7%). It is the only one of eight line-sides
       2+ SE below zero (SOG 1.5 Over +10.3%, SOG 2.5 Over +9.7%), and November was flat (+0.1%; Oct -37.5%, Dec -34.8%).
       The cutoff applies to this line only; do not extend it.
       Is making getting harder? (2026-12-12, operator: Novig warned both sides get harder with machine trading;
       `tmp/roi/maker_harder.py`). **Yes on competition, not yet shown in ROI.** SOG 2.5 book captures at 22Z, 11-22..27 / 11-28..12-04 /
       12-05..12-12: gap between the two best bids 9.5 / 5.8 / 3.8c (12-11 1.5c, 12-12 2.5c), Under orders per market 9 / 11 / 14, orders at
       the best Under price 1.3 / 1.8 / 1.9. Replay fills' closing markout Oct 19-31 +0.33c, Nov 1-15 +0.20, Nov 16-30 +0.11, Dec 1-11
       +0.03 (-0.25c per 30 days, SE 0.13); ROI -1.2 / -2.8 / +5.4 / +4.3% (SE 6-8). Live 12-12: 0 of 27 evening orders filled.
       Track all three in the weekly review. No setting changed.
       Books-lean-Over skip reads placeholder quotes (found 2026-12-12 on Connor: ProphetX 2.5 Over -290 / Under -630;
       `tmp/roi/books_lean_bad_quotes.py`). `books_under_p` takes every two-sided pair; `two_sided_lines.HOLD_CAP` already excludes such pairs
       elsewhere. ProphetX 2.5 pairs since 11-22: median implied sum 1.172, 54% outside .97-1.15 (other books 0-2%). With those out, 46 of the
       127 graded live books-lean-Over skips have no reason left (no real two-sided quote); they won 73.9% at .736 (+0.4 pts), so no
       lost edge shown. 9 of 351 live orders would have been skipped instead of kept. Paper: wrongly skipped 151 orders -1.4 pts, 11 fills
       -$23.7; kept 99 fills +$64.8; skipped on real quotes 272 fills -$22.9, so the rule stands on real quotes. Fixed 2026-12-12
       (operator "Yes, fix it"): `books_under_p` drops pairs above `HOLD_CAP`, then takes each player's latest snapshot.

### P2.115 Novig making: the model chooses which orders to post (research only, pre-registered 2026-12-03)

Operator 2026-12-03: "Use the model to choose which markets to make." The paper maker (P2.65) posts both sides of every market at
Novig fair minus a margin with no model; replay margin 1 point +2.6% (SE 1.3), daily ledger 11-22..12-02 +1.4% (1.8). Earlier model
checks against Novig (P2.65, 11-22) found the published Points and SOG models add nothing to Novig's close as takers; a maker's
question differs: whether the model can say which of our resting orders are the ones that lose when filled. Reused: the replay
(`backend/nhl/scripts/research_nhl_novig_paper_maker.py`, shared fill rule), the market-to-player join of
`tmp/novig_probe/model_vs_close.py` (normalised name + ET slate date + lane), published model rows from the weekly-evaluation cache
(as `tmp/roi/_toward_build.py`). Scratch `tmp/roi/maker_model.py`.

- Orders: the replay at margin 1 point, posted 3h before start, resting to start, 2026-09-25..12-02, Points 0.5, SOG 1.5 and 2.5,
  Saves. Model: the published model that slate (Points and SOG from the weekly-evaluation cache, Saves from `graded_saves.csv`),
  reported by generation (SOG baseline to 10-24, HGB V1 10-25..11-14, V2 from 11-15; Points HGB V1/OFFSET 10-10..10-31, 8cda6061
  11-01..11-14, c940ae2f 11-15..11-16, 2f0824cf from 11-17) and pooled. Anytime goals have no published model; left out.
- Rule fixed before running: post an order only when the model's probability for our side is at least our maker price (model EV
  >= 0 at our price). Report kept, skipped and all: fills, fill rate, ROI with SE by slate, by lane, side, month (Oct, Nov) and
  generation; and the full grid of filled orders by the model's EV for our side.
- Success (stated before running): for a lane, kept ROI above all-order ROI in both October and November, skipped ROI below kept, and
  kept ROI not negative; the current generation (SOG V2, Points 2f0824cf) reported apart. A consistent direction short of 2 SE is a
  lean. Second check on the daily ledger 11-22..12-02 (book midpoint fair). Nothing posts for real; no change to the ledger without
  the operator.
- Result 2026-12-03: FAILED in every lane. Replay 09-29..12-02: 8,181 markets, 91% with a published model row (Points 0.895, SOG
  0.909, Saves 0.978); 5,835 filled orders; the rule keeps about 56% of orders. Filled ROI % (SE by slate) all / kept / skipped, Oct
  then Nov: Points 0.5 -5.2 / -3.8 / -7.4 and +7.2 / +3.3 / +12.8; SOG 1.5 +4.0 / +12.0 / -5.9 and -0.8 / -3.1 / +1.5; SOG 2.5 +2.5 /
  +6.1 / -1.5 and +1.2 / -2.2 / +5.2; Saves +4.1 / +11.5 / -3.7 and +4.8 / -5.5 / +16.6. All lanes: Oct +2.3 / +7.9 / -4.4, Nov +1.9 /
  -1.6 / +5.9. The October help is the retired SOG baseline (SOG 1.5 kept +12.8 (4.5) vs skipped -6.9 (5.3)), as in P2.65's
  model-vs-close check; the HGB generations do not sort fills (SOG 1.5 V2 kept -2.6 vs skipped -3.5; Points 2f0824cf +4.1 (11.1) vs
  +0.1 (8.9)). Also seen: replay making on SOG since 11-15 (V2 period) is -3.0 (1.5) and -2.9 (2.5), matching the daily ledger's
  SOG 1.5 -3.6%. Script `tmp/roi/maker_model.py`, log `tmp/maker_model.log` (grids by model EV), rows `tmp/roi/maker_model_rows.pkl`.
- Live SOG 2.5 Under pick order, checked 2026-12-07 (operator: "if A does perform better then let's look at that option").
  The live maker (`novig_live_maker.select`) fills each game's $25 in Novig market-id order; market ids are UUIDv7, so that is the
  time the line was set, oldest first (as found 12-06). Paper ledger 11-22..12-06, 1-point SOG 2.5 Under orders, skip flags out, 14
  slates, 107 games, each game filled to $25 by one rule: oldest line first 426 orders, 163 fills, +$132.94 on $843.56 (+15.8%);
  model edge first 404 / 140, +$58.80 on $731.67 (+8.0%); newest first +14.3%; every order +6.8%. Model-edge first minus oldest
  first -$74.14 (SE 61.13 by slate). Oldest-first picks the bigger shooters (mean fair over 0.434 vs 0.405). Kept as is (operator);
  agrees with this item's result that the current models do not sort fills. Scratch `tmp/roi/sog25_pick_order.py`.
- Same orders by slate size, 2026-12-07 (operator: "larger slates underperformed smaller slates ... perhaps an adjustment to per
  game"). Oldest first to $25 a game, games = paper-ledger events that slate. 1-4 games 5 slates, $80.76 staked, +11.4% (SE 28.2);
  5-9 4 slates, $208.78, +4.3% (20.8); 10+ 5 slates, $554.02, +20.7% (6.2), all five 10+ slates profitable. No big-slate penalty for
  this plan, as the 11-26 replay found for the maker (the station's big-slate loss was taker forecasting). $25 a game kept.
  Scratch `tmp/roi/sog25_slate_size.py`.
- Same orders by team shot rates, 2026-12-07 (operator: "run it", after COL@NYI went 64 shots and all three Under fills lost).
  Each fill joined to that slate's first SOG feature file (`sog_feature_inputs`, last-10 team shots for and opponent shots allowed per
  game) by player name via `names_identity.csv`; 402 of 426 orders matched, 155 fills, all +13.1%, won 63.2% at a 55.3% average price.
  Thirds of fills, ROI / win minus price (SE): team shots for low +11.2% / +8.9 (6.8), mid +6.2 / +2.9, high +22.4 / +12.1 (6.9);
  opponent allowed low +3.4 / +4.6, mid +21.8 / +11.4, high +16.3 / +8.7; both added (pace) low +6.8 / +7.7, mid +3.8 / +0.6, high
  (>57.4) +28.7 / +15.4 (6.8). Fill rate the same by pace (38-40%). No sign takers pick off Unders on high-shot teams; the price
  already allows for them. No skip rule. Scratch `tmp/roi/sog25_team_shots.py`.
- Filled vs unfilled, 2026-12-07 (operator: "we are waiting for the highest shooters to fill ... when they play better teams they
  don't take"). Paper, every order graded: high shooters (Under price < .50) filled 39, won 64.1% at 44.6% (+19.6 pts); unfilled 60,
  45.0% at 42.7% (+2.3). Fill rate 38-41% whatever the opponent's shots allowed; vs stingy opponents filled +30.3 pts, unfilled
  -6.8. No adverse selection on paper.
- Live graded, 2026-12-07 (operator: "Yes, grade live"). Fills from `GET /v3/portfolio/fills` with the maker subaccount's read key
  (`NOVIG_MAKER_READ_KEY_ID`; the general read key returns no items), settlement from `market_history/markets.csv` or a read-only
  `/v3/history/markets/{id}` lookup (not saved). 12-04..12-07 settled: 91 orders, 40 filled (44%), $215.69 staked, -$1.10 (-0.5%);
  12-04 +$6.27, 12-05 +$4.89, 12-06 +$2.70, 12-07 1 pm game -$14.95 (3 of 3 lost); 12 evening orders not yet settled; Kucherov void.
  High shooters (Under < .50): 11 fills won 27.3% at 43.5%, -$17.54 (-38.8%), while their 14 unfilled won 64.3%; others 29 fills won
  65.5% at 59.3%, +$16.44 (+9.6%). Live is the reverse of paper on high shooters, about 1.1 SE below price on 11 fills: a watch, not
  a rule (skipping Unders under .50 would have cut paper's best group). Same markets 12-04..12-06: live 37 fills +$13.85 (+6.9%),
  paper 30 +$0.00; live-only 7 (live price sent at another time, or equal-price queue) won 71%, +$12.90. Scratch
  `tmp/roi/live_maker_grade.py`. Recheck weekly: high-shooter live fills vs unfilled, beside paper.
- Elite vs high shooters, 2026-12-07 (operator: "is there a separation in high shooters that become elite?"). Paper, every SOG 2.5
  Under 1-pt order 11-22..12-06, filled won minus price (SE): Under < .40 10 fills +31 pts; .40-.45 19 fills +14.8 (11.4); .45-.50
  31 fills +17.0 (9.0); .50+ 222 fills +0.5 (3.3). No elite separation; the gain sits in every band under .50. By period, paper
  11-22..12-03 high shooters (< .50) 49 fills about +22 pts, but 12-04..12-06 (the live days) 11 fills about +2 (.40-.50 won 44% at
  46%). So the live high-shooter slump matches paper on the same days; the earlier "live is the reverse of paper" compared
  different periods. Live by band incl. 12-07 evening: < .40 1-2, .40-.45 2-4, .45-.50 0-3 (Kucherov void). Scratch
  `tmp/roi/sog25_elite.py`.
- Pulled-goalie shots, 2026-12-07 (operator: "Measure the empty net shots."). Stored official play-by-play (`research_nhl_points_onice_xg`
  PBP_2025 + fills, PBP_2026; 1,793 regular-season games, 2025-26 and 2026-27 to 12-06); `situationCode` gives each goalie's state at
  each shot on goal. 55.4 SOG a game; 1.32 by a team with its own goalie pulled (extra attacker) and 0.38 at an empty net, 3.1% of
  all SOG; 67.9% of games have at least one. Skater games (prior season-to-date SOG/game, 10+ games, 48,854): Over 2.5 22.5%, 21.3%
  without pulled-goalie shots, so 1.2% of player-games flip Under to Over on them (5.3% of Overs); by tier <1.5 0.4%, 1.5-2.0 1.2%,
  2.0-2.5 2.3%, 2.5-3.0 3.0%, 3.0+ 3.6%. 77% of flips are extra-attacker shots by the trailing team, not empty-net shots. Paper SOG
  2.5 Under fills 11-22..12-06 (282 matched, 279 agree with Novig's settlement): 107 lost, 9 of them (8.4%) only on pulled-goalie
  shots, -$49.45; fills +$112.42 (+7.6%). Market prices are full-game, so this is already in the price; avoiding it needs a pregame
  sign of who trails late (untested). Scratch `tmp/roi/empty_net_shots.py`, player-games `tmp/roi/empty_net_player_games.pkl`.
- Underdogs flipped more? 2026-12-07 (operator: "Yes, test it"). Own team's pregame win probability: 2025-26 mean no-vig across
  books at T-15 (`normalized_moneyline_history.csv`, all 2,624 team-games), 2026-27 Novig MONEY last pregame trade, both sides
  normalised (929 of 962). High shooters (prior 2.5+ SOG/game), flipped Under to Over by pulled-goalie shots: big dog <.40 3.9%
  (643), dog .40-.47 3.4%, pick 3.5%, fav .53-.60 3.3%, big fav .60+ 2.3% (1,241). Dogs (<.47) vs favourites (>.53) pooled about
  3.6% vs 2.9%, about 1.3 SE; 2025-26 3.5 vs 3.1, 2026-27 4.0 vs 1.9. Favourites' shooters take as many pulled-goalie shots (empty
  net) as dogs' (extra attacker), 0.13-0.15 a game. Direction as expected, size under 1 point of Under win rate: no rule. Scratch
  `tmp/roi/empty_net_dogs.py`.
- Game total x high shooter, 2026-12-08 (operator: "probably a threat to under 2.5 when a high shooter and high scoring game are
  aligning"). Plan orders (paper 11-22..12-07, 442; live 12-04..12-07, 103; all matched) by morning median total line (6.0 or less /
  6.5+, as P2.118). Paper, all orders win vs price: high shooters (Under < .50) 6.0 or less 61.0% vs .438 (41), 6.5+ 46.3% vs .432
  (67); others 59.2% vs .595 (142), 63.5% vs .593 (192). Fills ROI: high 6.0 or less +60.4% (21), 6.5+ +24.0% (24); others +0.9% (53),
  +7.2% (75); all 6.0 or less +14.9%, 6.5+ +10.6%. High shooters' margin over price falls from +17 to +3 points in 6.5+ games (about
  1.4 SE) but stays positive; others do better in 6.5+. Live too small (high shooters 2-5 in each band). Direction as the operator
  expected, not separated: no rule; recheck at the 12-13 review. Scratch `tmp/roi/sog25_total_shooter.py`.
  Recheck 2026-12-14 (missed at the 12-13 review; operator: "you didn't check makes"), live 12-04..12-13, all matched. Fills: 6.5+ 29-27,
  -$14.50 (-4.9%); 6.0 or less 17-19-1, -$34.77 (-17.4%); difference 95% [-22, +47] points. 12-04..12-08 -4.0% vs -32.1%,
  12-09..12-13 -7.2% vs +16.1%. Sent and skipped orders, settled vs price: high shooters (Under < .50) 6.5+ 41.5% vs .430 (60), 6.0 or
  less 49.9% vs .421 (44); others 70.8% vs .640 (195), 66.0% vs .643 (206). Both directions match the paper read (dates overlap
  12-04..12-07). High-shooter fills lost about the same in both (-20.5%, 19; -20.3%, 10). No game-total rule. Scratch `tmp/roi/makes65b.py`.
- Opponent shots allowed, 2026-12-08 (operator: are the losses making matchups matter more?). The SOG model already takes
  `opp_sa_10`. Same plan orders joined to the slate's `sog_features.csv` (`opp_d10_sf_allowed_per_game`; 373 of 442 paper matched by
  name), split in thirds (cuts 25.9 / 28.4). Paper win minus price: opponent allows few +2.0 pts (127, ROI +0.3%), middle +4.3 (122,
  +23.0%), many +8.5 (117, +21.6%); about 1 SE apart, and the market already prices Unders cheaper against high-volume-allowing
  opponents (.539 vs .563). 12-01..12-07 every third shrank (-0.2 / +0.6 / +3.3). 12-08 live (NHL counts, 15 graded): opponent
  allows few 1-6, middle 1-3, many 0-3. Losses are not gathering in soft matchups; the decline is across matchups. No rule;
  recheck at the 12-13 review. Scratch `tmp/roi/sog25_matchup.py`.

### P2.114 Points: power-play scoring for top power-play players, on the weekly long fit (research only, pre-registered 2026-12-03)

Operator 2026-12-03: "Pre-register it" (the model-side fix for P2.113's error: WEEKLY_LONG's Unders on high-PP players, pp_hl30 >
2.90, lost -12.4% / -10.4% in 2025-26 / 2026-27). Existing work reused, not rebuilt: P2.52 step 1
(`backend/nhl/scripts/research_nhl_points_pp_component.py`, 2026-11-15) built P1 (production + PP inputs) and P2 (non-PP model + PP
points component) on the old production recipe and 2023-25 rows; P2 narrowed the top-unit miss (live 54.5% -> 56.6% vs 59.2%) but
over-predicted the 1-2 minute band, and neither moved live log loss beyond noise (P2.52 stage 2). Not tried: either form on the
long, weekly-refit fit, or graded on the high-PP group against the market. This extends that script's PP rate (shrunk to the
league by position, 160 PP minutes) and tonight's PP minutes (share of team PP time x drawn/conceded) unchanged.

- Data: official `skater/powerplay` per player-game (ppPoints, ppGoals, ppTimeOnIce) as captured by
  `research_nhl_sog_situation_ablation.py --fetch`, extended from 2026-11-15 to 2026-12-02 (public NHL stats API). Training seasons
  2016-17..2022-23 have no official PP points saved: derive them from the saved backfill play-by-play (goal events: scorer and
  assists, PP when the scoring team has more skaters on the ice by `situationCode`). Gate before any fit: built 2023-24 (backfill)
  against official ppPoints, 99% of player-games exact; if it fails, stop and report.
- Arms, same training seasons, recipe and weekly refit weeks as WEEKLY_LONG (P2.111): BASE = WEEKLY_LONG; PPI = + the three P1
  inputs (shrunk PP points per PP minute, tonight's PP minutes, their product); PPC = the P2 form (goals and assists models fitted
  to non-PP goals and assists, plus expected PP points as a Poisson component).
- Grading on 2024-25, 2025-26 and 2026-27 to 12-02: Poisson log loss x1000 against BASE, all rows and by PP third (P2.113 cut points
  1.93 / 2.90); level by month for high PP; P2.113's market check at Points 0.5 in both seasons (difference slope overall and high
  PP, EV 0+ ROI of high-PP Unders and of all plays); the full EV band grid for 2025-26 (all books) and Oct-Nov 2026 (all books and
  the four).
- Success (stated before running): an arm passes when (1) high-PP log loss beats BASE in each graded season, (2) all-row log loss
  is not worse than BASE by more than 1 SE in any season, and (3) high-PP Under EV 0+ ROI improves in both 2025-26 and 2026-27 with
  total EV 0+ ROI not lower in either. A consistent direction short of 2 SE is a lean. Operator approval before any shadow.
- Data 2026-12-03: the stats API now returns at most 100 rows per call and pages overlap without a sort, so
  `research_nhl_sog_situation_ablation.fetch` pages with `start` and a fixed playerId/gameId sort (earlier captures unchanged);
  2026-11-15..12-02 added (4,392 rows, every page unique). Backfill PP points (`build_nhl_points_pre2023_logs.py --pp`): 2023-24 gate
  100% exact on 47,221 player-games (4,823 PP points both ways); 2015-16..2022-23 built. BASE equals P2.111 WEEKLY_LONG exactly.
- Result 2026-12-03: FAILED, both arms. Log loss x1000 against BASE, high PP (2024-25 / 2025-26 / 2026-27): PPI +0.22 (0.45) / +0.26
  (0.38) / +0.57 (0.69); PPC +1.20 (1.25) / +3.05 (1.03) / +1.15 (1.95). All rows: PPI +0.23 (0.14) / -0.17 (0.12) / -0.06 (0.21);
  PPC +0.41 / +0.64 (0.32) / +0.13. High-PP Under EV 0+ ROI at Points 0.5 (2025-26 / 2026-27): BASE -12.4 / -10.4, PPI -11.4 / -11.0,
  PPC -11.9 / -7.7; total EV 0+ BASE -5.0 / -1.6, PPI -5.3 / -2.3, PPC -6.6 / -2.4. Diagnosis: the count shape is right for top PP
  players (variance/mean 1.00-1.04; Poisson P(1+) matches once the mean matches); their mean is what misses, and the miss changes
  sign by season: 2024-25 model 0.923 vs actual 0.880 (high), 2025-26 0.888 vs 0.914 and 2026-27 0.893 vs 0.934 (low). PP inputs
  from past games cannot see a season's change in top-unit scoring; PPC's PP rate, shrunk to last season's league rate, lags it
  further. Predictions `predictions_p2_114.pkl`; grader `tmp/roi/pts_p2114_grade.py`, log `tmp/pts_p2114_grade.log` (full grids).

### P2.113 Points: where the model's differences from the market are right (research only, pre-registered 2026-12-03)

Operator 2026-12-03: "beating the market is done from finding a piece the market is missing ... proceed with differences." The level
measurement (P2.112) showed the market gap is player differences, not level. Earlier: P2.56 (retired models, 177 big Points
disagreements: market closer), P2.95 (SOG skip layer). This grades every difference, not just the biggest, with the current best
candidate. Scratch `tmp/roi/pts_differences.py`.

- Model: WEEKLY_LONG (P2.109/P2.111 predictions, out of sample). Seasons: 2025-26 (prices from the daily 2025 prop snapshots,
  `backend/nhl/exports/odds_history`, about 7 pm ET, unstarted events, US books) and 2026-27 Oct-Nov (1 pm prices,
  `tmp/roi/toward_bands.pkl`). Market fair = median proportional no-vig over books quoting both sides (2+). Points 0.5 primary; 1.5
  reported.
- Difference D = logit(model P(Over)) - logit(market P(Over)), centred within each slate so the league level is removed (P2.112).
  Statistic: b in a logistic fit of the Over result on logit(market) as offset plus D. b > 0: the model's differences carry
  information the market lacks; b < 0: the market is right where they differ. SE by bootstrap over slates.
- Groups fixed before running (cut points from 2025-26 thirds, applied to both seasons): forward / defence; PP time (pp_hl30) thirds;
  TOI (toi_hl30) thirds; shot rate (sog60_hl30) thirds; scoring rate (pts60_hl30) thirds; linemates (lm_pts60) thirds; games this
  season under 10 / 10-29 / 30+; TOI rising (toi_up) yes / no; home / away; market P(Over) under 0.35 / 0.35-0.50 / 0.50+; model
  above / below market.
- Also per group: EV 0+ ROI of the model as bet (uncentred), all books, both seasons.
- Success (stated before running): a group is a piece the market misses when b > 0 in both seasons and pooled b is 2+ SE above 0,
  with EV 0+ ROI not negative in either season; a consistent direction short of 2 SE is a lean. Groups with b < 0 in both seasons
  are model error to fix on the model side. Nothing changes in models or searches without the operator.
- Result 2026-12-03: no piece the market misses (bar not met); one model error found in both seasons. Points 0.5, 2025-26 10,922
  rows (124 slates, 7 pm US books) and 2026-27 6,813 (50 slates, 1 pm). Overall b +0.10 (0.12) / +0.06 (0.15), pooled +0.08 (0.10):
  the model's slate-centred differences carry almost nothing beyond the market. No group has b > 0 in both seasons at 2 SE with ROI
  not negative; closest leans: low shot rate b +0.23 / +0.23 (pooled z 1.8, ROI -2.2 / +0.2), market P(Over) under 0.35 +0.10 /
  +0.44 (z 1.5), under 10 games +0.30 / +0.14 (z 1.3). Model error: high PP time (pp_hl30 > 2.90) b -0.01 / -0.61, EV 0+ ROI -9.5
  (3.1) / -6.6 (3.0); its Under plays -12.4 (3.9) n1,079 / -10.4 (4.7) n1,040, and the rest of the EV 0+ plays -3.4 (1.6) / +0.3
  (1.7) against all -5.0 / -1.6. Same for market P(Over) 0.50+ (EV 0+ -8.1 / -6.1). In those groups the market itself is low on
  Overs (high PP hit 0.582 vs market 0.560; 0.604 vs 0.582) but the best Over price's break-even (0.589 / 0.592) takes it: every
  high-PP Over at best price -1.1 (1.8) / +1.8 (2.4). Points 1.5: b +0.19 (0.40) / +0.22 (0.13), 2025-26 has only 870 rows. Reading:
  the model's Unders on top power-play players are model error (it under-rates their scoring, as the market does a little less);
  fix on the model side. Log `tmp/pts_differences.log`; rows `tmp/roi/pts_differences.pkl`; 2025-26 quotes `tmp/roi/pts_q25.pkl`.

### P2.112 Points: drop October and April from every season (research only, pre-registered 2026-12-03)

Operator 2026-12-03: "try removing october and april from every season." P2.110/P2.111: every league-scale window over-shot October
2024 (0.498-0.506 vs 0.481) by carrying the previous season's end into a new season's start; April runs high in most seasons
(2025-26 0.466). The season's ends may not follow the same rules as its middle. Before this, P2.111 confirmed the 2026-27 actuals
against the NHL's season totals (0.4686 vs 0.4685). Extends `main_window` in `research_nhl_points_mem_role_lineup.py`.

- Months removed from every season, for training, the league rate, selection and grading: September, October, April and May (the
  season's first and last months; September and May are the few early or late games). 2020-21 (January to May) keeps its January
  start; its April and May go. Nothing else changes from P2.111 (same four windows, selection on 2018-19..2023-24, the chosen window
  weekly).
- Arms: STATIC_LONG_X and WEEKLY_LONG_X (plain, trained without those months), the four static window arms and WEEKLY_LONG_LG_X
  (chosen window), and for reference WEEKLY_LONG trained on all months (P2.111) on the same rows.
- Grading on November to March of 2024-25 and 2025-26, and November 2026 (2026-27 has no other kept month yet).
- Success (stated before running): WEEKLY_LONG_X beats WEEKLY_LONG (all months) on log loss over the graded rows (lean), and the
  chosen-window arm beats WEEKLY_LONG_X in each graded season with no month over-shooting actual by more than WEEKLY_LONG_X's.
  Then level by month, log loss against the market and the full EV band grid for November 2026, all books and the four (October
  is outside the test by design). Operator approval before any shadow.
- Result 2026-12-03: FAILED on both parts. Removing the season's ends makes the model worse: WEEKLY_LONG_X minus WEEKLY_LONG (all
  months) +0.20 (0.22) / +0.25 (0.20) / +0.81 (0.40) x1000 in 2024-25 / 2025-26 / Nov 2026. Selection on 2018-23 again finds every
  window worse than plain in total (W7 +0.92, W30 +0.73, W100 +0.99, STD +0.80; better only in 2020-21 and 2021-22); W30 chosen.
  WEEKLY_LONG_LG_X minus WEEKLY_LONG_X -0.06 (0.20) / +0.01 (0.23) / -0.49 (0.61): not better in each season, and February 2026
  over-shoots more (0.483 vs actual 0.466; X 0.455). Nov 2026 level: actual 0.469, all-months weekly 0.447, X 0.444, LG 0.461.
  Market gap at 0.5 (Nov 2026, n 3,862): all-months weekly +4.9, X +5.5, LG +5.0. EV 0+ ROI Nov 2026, all books: all-months -1.5,
  X -1.7, LG -1.3 (SE about 2); four books -3.4 / -2.9 / -2.2. Differences within SE. Full grid `tmp/pts_p2112_grade.log`;
  predictions `artifacts/analysis/nhl/points_mem_role_lineup_2026-12-02/predictions_p2_112.pkl`. WEEKLY_LONG on all months
  (P2.109) stays the best Points candidate.
- Measurement 2026-12-03 (operator "run the measurement"; no model change, no shadow): how much of the market gap is level. WEEKLY_LONG
  (2026-27, P2.111) rescaled by its own season-to-date miss (actual/model, weight n/(n+2,250) toward 1.0; 2,250 = player-game
  variance 0.50 over the squared season-to-season level change, 0.0149) and by the hindsight ratio (1.045, upper bound). Level in Nov
  2026: 0.447 raw, 0.465 season-to-date, 0.468 hindsight (actual 0.469). Log loss minus market at Points 0.5: Oct +5.4 / +4.9 / +4.1,
  Nov +4.9 / +4.3 / +4.1 (SE 1.3). Even a perfect level closes about a sixth of the gap; the rest is player differences. EV 0+ ROI
  Oct+Nov all books -1.9 / -1.9 / -2.3, four books -3.3 / -2.8 / -3.0 (SE 1.4-1.8): no change. Script `tmp/roi/pts_level_measure.py`,
  log `tmp/pts_level_measure.log`.

### P2.111 Points: which window for the league scale (research only, pre-registered 2026-12-03)

Operator 2026-12-03: "is one month too long of a window? should it be 7 days, or daily? ... the level step also retracts, correct?
test them." P2.110 (30-day window, 12,000 player-games) reached the 2026 level but chased month-to-month swings about 30 days late
(over-shot 2024-25, lost ROI). Same structure as P2.110 (target / rate with weight = rate, prediction x rate; goals and assists
apart; rate updated daily from games before the slate); only the window changes. Extends `league_rolling` in
`research_nhl_points_mem_role_lineup.py`.

- Windows, fixed in advance: W7 (most recent 2,800 player-games, about 7 days), W30 (12,000, P2.110), W100 (40,000, about 100
  days), and STD (season to date anchored on last season: (12,000 x last season's full-season rate + this season's totals) /
  (12,000 + this season's player-games); starts at last season's level, not its last 30 days).
- Selection on older seasons only: for each test season 2018-19..2023-24, a static fit on the seasons before it (from 2016-17) per
  window and plain; the window with the lowest total Poisson log loss of points over those six seasons is chosen.
- Grading on 2024-25, 2025-26, 2026-27 (to 11-30): WEEKLY_LONG_LG with the chosen window against WEEKLY_LONG (P2.109 scheme). The other
  windows are reported with static fits on the same seasons (log loss and level by month), so every window's behaviour is shown.
- Success (stated before running): P2.110's bar for the chosen window: beats WEEKLY_LONG in all three seasons (lean), by more than
  2 SE in 2025-26 or 2026-27, and no 2024-25 month over-shoots actual by more than WEEKLY_LONG's. Then level by month, log loss
  against the market at 0.5, 1.5, 2.5, and the full EV band grid (negative bands included), October and November 2026, all books and
  the four. A pass still needs operator approval before any shadow (level-steering structure).
- Result 2026-12-03: FAILED. Selection on older seasons: every window was worse than no scale, in five of six seasons (log loss
  minus plain x1000 per row over 2018-19..2023-24: W7 +1.02, W30 +0.61, W100 +0.88, STD +0.77; only 2021-22 better). W30 was chosen
  as the least bad, so the graded arm is P2.110's: WEEKLY_LONG_LG minus WEEKLY_LONG +0.53 (0.20) | -0.16 (0.21) | -0.16 (0.35)
  (2024-25 | 2025-26 | 2026-27). Static windows minus STATIC_LONG: W7 +0.66 / +0.21 / +0.25; W30 +0.42 / -0.25 / -0.23; W100 +0.51 /
  -0.40 (0.16) / -0.38; STD +0.44 / -0.21 / -0.10. Every window over-shoots October 2024 (0.498-0.506 vs 0.481) and November 2024
  (0.451-0.471 vs 0.436). Level November 2026: W7 0.474, W30 0.465, W100 0.464, STD 0.463, plain 0.446, actual 0.469. Market gap at
  0.5: plain weekly +5.1, W30/W100 static +4.9. EV 0+ ROI Oct+Nov 2026 all books: plain weekly -1.9 (1.4), W30 weekly -3.9, static
  plain -2.4, W7 -3.0, W30 -3.0, W100 -2.9, STD -3.1; four books -3.3 to -4.5, none better than plain. Full grid
  `tmp/pts_p2111_grade.log`; predictions `predictions_p2_111.pkl`, selection `p2_111_selection.json`. Reading: over nine seasons a
  league scale on the player model hurts more often than it helps, at every window; it moves the average toward actual, but
  league scoring's swings do not carry over to the next weeks, so scaling every player by them adds error. The level gap stays open;
  no level-step route is supported by the data.

### P2.110 Points: scale by the league's rolling scoring rate (research only, pre-registered 2026-12-03)

Operator 2026-12-03: "one player compared to another is league scoring. is there a solution that uses rolling stats?" then "test it".
P2.101 (league level as an input) failed because trees cannot go past the training range; P2.104's GLM offset learned its own
(wrong-signed) coefficient; P2.102/P2.46 made inputs relative, not the target. Here the league's rolling rate enters the model's
structure with a fixed one-for-one scale. It does the work of a level step (P2.46 REL_LEVEL), learned inside training rather than
added after; recorded as such. Extends `research_nhl_points_mem_role_lineup.py` (reuses `fit_weighted` from P2.101 and P2.109's weekly
scheme).

- League rolling rate per date d, separately for goals and assists: league goals (assists) per played player-game over the most recent
  12,000 player-games before d (about 30 days of games; it carries over from the end of last season in the first weeks). Fixed in
  advance.
- LG arms: Poisson HGB, production settings, PROD_MRL inputs, fitted on target / rate with sample weight = rate (the Poisson
  equivalent of a log-rate offset); prediction = model output x the rate on the slate date. Goals and assists apart.
- Arms: STATIC_LONG and WEEKLY_LONG (P2.109 recipes, 2016-17 on) and the same two with the rolling scale (STATIC_LONG_LG,
  WEEKLY_LONG_LG). Test seasons 2024-25 (the lower-scoring season, where the scale must follow scoring down), 2025-26, and 2026-27 to
  11-30; weekly as P2.109, static fit once per season on the seasons before it.
- Success (stated before running): WEEKLY_LONG_LG beats WEEKLY_LONG on Poisson log loss of points in all three seasons (lean), by
  more than 2 SE in 2026-27 or 2025-26; and in 2024-25 its expected points per game do not over-shoot actual by more than WEEKLY_LONG's
  in any month. Then expected vs actual by month (does November 2026 reach 0.469), log loss against the market at 0.5, 1.5 and 2.5,
  and the full EV band grid (negative bands included), October and November 2026, all books and the four.
- A pass would still need operator approval before any shadow, as a level-steering structure. Nothing changes in production or the
  shadows.
- Result 2026-12-03: FAILED. It reaches the 2026 level but follows the league with a lag, over-shoots, and loses money. Log loss
  x1000, SE by slate (2024-25 | 2025-26 | 2026-27): WEEKLY_LONG_LG minus WEEKLY_LONG +0.53 (0.20) | -0.16 (0.21) | -0.16 (0.35);
  STATIC_LONG_LG minus STATIC_LONG +0.42 (0.21) | -0.25 (0.20) | -0.23 (0.39). Level, expected vs actual: November 2026 0.467 vs
  0.469 (WEEKLY_LONG 0.447), October 0.462 vs 0.469. But 2024-25 over-shoots more than WEEKLY_LONG: October 0.496 vs 0.481 (0.475),
  November 0.467 vs 0.436 (0.457), because the rate carried 2023-24's late-season level into a season that started lower; and
  February 2026 0.482 vs 0.466. Market gap: 0.5 WEEKLY_LONG +5.1, WEEKLY_LONG_LG +4.9; 1.5 +1.7 / +1.2; 2.5 +3.2 / +3.1. EV 0+ ROI
  Oct+Nov 2026: all books WEEKLY_LONG -1.9 (1.4), WEEKLY_LONG_LG -3.9 (1.9) (October -2.6 vs -6.8); four books -3.3 vs -3.5. Full
  grid `tmp/pts_p2110_grade.log`; predictions `predictions_p2_110.pkl`. Reading: a one-for-one rolling scale fixes the average
  but also passes month-to-month swings in league scoring into every player, about 30 days late; the model's added Overs in October
  2026 lost. Not shadowed.

### P2.109 Points: the current season in training (research only, pre-registered 2026-12-03)

Operator 2026-12-03: "yes, Pre-register a Points test with the current season in training." P2.103: the trees cannot predict above
the scoring level of the seasons they trained on, and 2026-27 sits above every one (November 2026 actual 0.469, the long arms
0.445-0.448, P2.108). Adding this season's own games is the one model-side route to its level not yet tried; it is not a level step
or calibration. Searched first: P2.83 (`research_nhl_sog_weekly_refit.py`) tested weekly refits for SOG only (V2 alone gained nothing
because its inputs are already rolling rates; the richer arm gained about 2 SE in 2026-27; operator then chose no weekly refit for
SOG). P2.101 weighted past seasons by recency and failed; that had no current-season rows. Extends
`research_nhl_points_mem_role_lineup.py` with P2.83's weekly scheme.

- Rows: the P2.108 frame (2016-17..2023-24 from the backfill, 2024-25 on from the research build; 2026-27 to 11-30, the play-by-play
  end). PROD_MRL recipe at production settings.
- Each test week (Monday to Sunday) is predicted by a fit on every game before that Monday, so the current season enters training as
  it goes. Arms: WEEKLY_LONG (all seasons 2016-17 on, the `PROD_MRL_LONG` shadow's seasons) and WEEKLY_BASE (2023-24 on). Comparators
  fit once per window as in P2.108: STATIC_LONG (2016-17 through the last full season) and BASE.
- Test weeks: 2025-26 regular season and 2026-27 to 11-30.
- Success (stated before running): WEEKLY_LONG beats STATIC_LONG on Poisson log loss of points by more than 2 SE (by slate) over
  2025-26 and is not worse on 2026-27. Then the level: expected vs actual points per game by month (does November 2026 move toward
  0.469), and whether the gap shrinks as a season goes on. Then log loss against the market at 0.5, 1.5 and 2.5, and the full EV band
  grid (negative bands included), October and November 2026, all books and the four. WEEKLY_BASE is read the same way against BASE.
- Nothing changes in production or the shadows without the operator; a refitting shadow would need its own approval.
- Result 2026-12-03: the log-loss bar is MET; the level does NOT move. Weekly fits: 34 weeks of 2025-26 and 9 of 2026-27 (to 11-30;
  15,443 current-season rows by the last week, against about 440,000 older ones). Log loss x1000, SE by slate (2025-26 | 2026-27):
  WEEKLY_LONG minus STATIC_LONG -0.41 (0.13) | -0.21 (0.18); WEEKLY_BASE minus BASE -0.73 (0.30) | -0.32 (0.29); WEEKLY_LONG minus
  BASE -1.23 (0.33) | -1.72 (0.52); STATIC_LONG minus BASE -0.82 (0.32) | -1.50 (0.54). Level, expected vs actual: November 2026
  WEEKLY_LONG 0.447, STATIC_LONG 0.446, BASE 0.443, actual 0.469; in 2025-26 the weekly gain grows a little through the season
  (January 0.449 vs 0.446, February 0.457 vs 0.453, actual 0.474 / 0.466). Market gap: 0.5 BASE +6.9, STATIC_LONG +5.6, WEEKLY_BASE
  +6.3, WEEKLY_LONG +5.1; 1.5 +3.2 / +2.1 / +2.7 / +1.7; 2.5 +5.7 / +4.9 / +5.3 / +3.2. EV 0+ ROI Oct+Nov 2026: all books -2.9 (1.3) /
  -2.4 / -2.2 / -1.9 (1.4); four books -3.8 / -3.3 / -3.0 / -3.3. Full grid `tmp/pts_p2109_grade.log`; predictions
  `predictions_p2_109.pkl`. Reading: this season's games improve the shape (WEEKLY_LONG is the closest Points model to the market yet)
  but are too few rows to lift the trees' level; the level gap is not closed by any training-data route tried (P2.100-P2.109).

### P2.108 Points: 2020-21 back in, and 2016-17 as a training season (research only, pre-registered 2026-12-03)

Operator 2026-12-03: "do both." League per team-game from the P2.105 backfill: SOG 30.22 / 31.95 / 31.45 / 31.40 / 29.96 / 31.62 /
31.24 / 30.28 and points per SOG 0.241 / 0.246 / 0.254 / 0.253 / 0.260 / 0.264 / 0.270 / 0.273 (2016-17..2023-24). 2020-21 is the
one older season like today (shots down, conversion up); LONG_NOCOVID leaves it out. 2016-17 has been warm-up only; backfilling
2015-16 (1,230 games, the same P2.105 sources and parity rules, plus 2014-15 skater totals for the prior-season inputs) makes
2016-17 trainable. Extends `backfill_nhl_points_pre2023_raw.py` (2015 added to the schedule) and the season-list loaders in
`research_nhl_points_mem_role_lineup.py`.

- One older frame built from 2015-16 onward for every arm (2015-16 warm-up only); 2023-24 onward as P2.106.
- Arms, PROD_MRL recipe at production settings (P2.107: tuning did not help): LONG_NOCOVID (2017-18 on, without 2019-20 and
  2020-21; reference), WITH2021 (2017-18 on, without 2019-20), FROM2016 (2016-17 on, without 2019-20 and 2020-21), FROM2016_WITH2021
  (2016-17 on, without 2019-20), and BASE (2023-24 on).
- Same four windows and grading as P2.106. Success (stated before running): an arm beats LONG_NOCOVID on Poisson log loss of points
  in all four windows (lean), and beats BASE by more than 2 SE in both 2025-26 windows and is not worse in 2026. Then expected vs
  actual by month, the market gap at 0.5, 1.5 and 2.5, and the full EV band grid (negative bands included), October and November
  2026, all books and the four. 2015-16 data: game coverage and stats-API PP TOI coverage reported before the run.
- If the P2.107 follow-up (2023-24 rebuilt from the backfill) shows the database and backfill 2023-24 inputs disagree, that is
  reported first and the arms above are not run until the operator decides which 2023-24 to train on. Nothing changes in production
  or the shadows without the operator.
- 2023-24 check, 2026-12-03 (`--fold2023`, `fold2023_inputs.csv`): the database-built 2023-24 rows (`frames()` + `mrl_inputs`) have
  every MEM_ROLE and LINEUP input missing (100%; 2024-25 on under 7%), because the SOG lineup frame has no 2023-24 events; the trees
  see them as zero. Points memory (pts60_hl*, lm_pts60) starts without prior-season history there (correlation 0.80-0.90 with the
  backfill build). The 14 production inputs agree (correlation 0.99+), and 47,221 rows match one to one. The P2.107 2023 selection
  fold held out on the backfill build: every setting within 0.5 x1000 (goals 435.0-435.6, assists 602.3-602.6), so the 23-round
  stop came from the database rows. Every PROD_MRL fit that includes 2023-24 (P2.96-P2.107 BASE and long arms) trained on those
  zeros. Operator 2026-12-03: "Yes, use backfill 2023": P2.108 builds 2015-16..2023-24 from the backfill and takes 2024-25 on from
  the database; all arms, BASE included, use those rows.
- Shadow refit 2026-12-03 (operator: "Refit the shadow on Backfill 2023"): `TOTALS_PPU_3S_MRL` trained on those zeros (contract
  coverage 66% for SOG memory). New arm `TOTALS_PPU_3S_MRL_B23` (identity `7d2e45f5…`, 140,461 rows, refit exact, live parity as
  the MRL arm; 2023-24 MRL from the backfill build, coverage 99%). The old arm keeps running with its own record. First slate 12-03:
  on the 16:30 capture, 600 player-games, expected points 0.402 vs the old arm's 0.409 (mean absolute difference 0.025).
- Result 2026-12-03 (2015-16 backfill: 1,230 games, stats-API PP TOI 100%, attempts 98.5%; 2023-24 from the backfill; MEM_ROLE /
  LINEUP missing under 1% in every season): the bar is NOT met. Log loss x1000, SE by slate (2024-25 fwd | 2025-10..12 | 2026-01..04
  | 2026-10..): minus LONG_NOCOVID: WITH2021 -0.09 (0.24) | +0.02 (0.27) | -0.15 (0.22) | -0.20 (0.33); FROM2016 -0.11 (0.24) | -0.17
  (0.29) | +0.10 (0.22) | +0.24 (0.30); FROM2016_WITH2021 -0.11 (0.26) | -0.19 (0.27) | -0.03 (0.25) | -0.10 (0.38). Only
  FROM2016_WITH2021 is better in all four, each well inside 1 SE. Minus BASE: FROM2016_WITH2021 -3.20 (0.63) | -0.70 (0.47) | -1.40
  (0.43) | -1.47 (0.58), short of 2 SE in October-December 2025; LONG_NOCOVID -3.08 (0.60) | -0.52 (0.48) | -1.36 (0.45) | -1.36 (0.46).
  With 2023-24 rebuilt, the long fit's 2026-27 gain over BASE is about 3 SE (P2.106: -0.78, 1.7 SE). Level unchanged: November
  2026 expected 0.443 BASE, 0.445-0.448 long arms vs actual 0.469. Market gap: 0.5 BASE +6.9, long arms +5.8 to +6.0; 1.5 +3.2 vs
  +1.6 to +2.3; 2.5 +5.7 vs +4.2 to +5.1. EV 0+ ROI Oct+Nov 2026: all books BASE -2.9 (1.3), LONG_NOCOVID -2.4, WITH2021 -2.5, FROM2016
  -2.2, FROM2016_WITH2021 -2.3; four books -3.8 (1.3), -2.5, -3.4, -3.0, -3.2. Full grid `tmp/pts_p2108_grade.log`; predictions
  `predictions_p2_108.pkl`. Reading: 2020-21 and 2016-17 change the long fit by less than noise; the long fit (2017-18 on) is the
  gain, and with clean 2023-24 rows it beats BASE everywhere. The 2026 level gap remains.
- Shadow 2026-12-03 (operator: "regardless of missing bar add the missing seasons"; asked which, "All 2016-17 to 2025-26", 2019-20
  included): `PROD_MRL_LONG` (identity `a02b2ee4…`, 440,837 rows, refit exact, MRL live parity as the MRL arm). First slate 12-03;
  on the 16:30 capture expected points 0.400 (MRL 0.409, MRL_B23 0.402). Open question raised the same day: Points has never been
  tested with the current season in training (P2.83 tested it for SOG only); that is the one model-side route to the 2026 level not
  yet tried.

### P2.107 Points: tune the long fit (research only, pre-registered 2026-12-03)

Operator 2026-12-03: "Yes, pre-register it." P2.106: LONG_NOCOVID (fit from 2017-18 without 2019-20 and 2020-21) leans better than
BASE in all four windows (-2.21 / -0.93 / -1.86 / -0.78 x1000), short of 2 SE in October-December 2025. It trained on about 3.5 times
the rows with production's settings (Poisson loss, 100 rounds, 15 leaves, l2 1.0, default learning rate 0.1, no early stopping).
Searched first: P2.46 (2026-11-16) tried more capacity on two seasons. 300 rounds, or 300 with 31 leaves, were worse everywhere
(holdout +0.6 and more), so on little data more capacity overfits; it was never tried on the long fit. The architecture bake-off
(`build_nhl_points_architecture_bakeoff.py`) used production settings only. Extends `research_nhl_points_mem_role_lineup.py`.

- Selection uses training data only, per test window, separately for goals and assists. Fit on the training seasons except the
  last one, score Poisson deviance on the last training season, pick the best setting and round count (up to 1,000, the best
  round on that held-out season), then refit on all training seasons with that setting and round count.
- Settings, fixed in advance: learning rate 0.05; leaves 15 or 31; minimum rows per leaf 20 (default) or 200; l2 1.0. That is
  four settings, each with its best round count. Production's (0.1, 15 leaves, 100 rounds) is scored on the same held-out season
  as a reference.
- Arms, LONG_NOCOVID rows and P2.96 inputs: LONG_NOCOVID (production settings, as P2.106), TUNED (the selected setting), and BASE
  for reference. Same four windows and grading as P2.106; the chosen setting and round count are printed per window.
- Success (stated before running): TUNED beats LONG_NOCOVID on Poisson log loss of points in all four windows (lean), and beats BASE
  by more than 2 SE in both 2025-26 windows and is not worse in 2026 (P2.106's bar). Then expected vs actual by month, the market gap
  at 0.5, 1.5 and 2.5, and the full EV band grid (negative bands included), October and November 2026, all books and the four.
  Expected: tuning changes shape, not level. The 2026-27 level gap (P2.103) and the 2024-25 over-shoot are not tuning problems
  and are reported, not counted against TUNED. Nothing changes in production or the shadows without the operator.
- Result 2026-12-03: FAILED. TUNED minus LONG_NOCOVID (x1000, SE by slate): +2.97 (0.37) 2024-25 fwd, -0.31 (0.24) Oct-Dec 2025,
  +0.16 (0.24) Jan-Apr 2026, +0.23 (0.29) 2026-27, so it beats the untuned long fit in one window of four. TUNED minus BASE: +0.76
  (0.59), -1.24 (0.49), -1.70 (0.50), -0.55 (0.55), no better than LONG_NOCOVID minus BASE (-2.21 / -0.93 / -1.86 / -0.78).
  Selection: on the 2024 and 2025 held-out seasons every setting, production's included, scored within 0.5 x1000 of the others,
  so production's settings are already near the best for this data. On the 2023 held-out season (fit through 2022-23) selection
  stopped goals at 23 rounds and assists at 12 to 469, which cost 2024-25 +2.97. Level unchanged (2026-27 Oct/Nov expected 0.458
  vs actual 0.469; LONG_NOCOVID 0.455). Market gap: 0.5 +5.7 (LONG_NOCOVID +5.3, BASE +5.8); 1.5 +2.6 (2.0, 2.7); 2.5 +4.1 (4.2,
  6.8). EV 0+ ROI Oct+Nov 2026: all books -3.7 (1.6) n9637 (LONG_NOCOVID -2.9, BASE -2.4); four books -4.2 (1.7) n7973 (-3.5,
  -3.9). Full grids in `tmp/pts_tune.log`. Conclusion: the model's settings are not what holds the long fit back; keep production
  settings for any long-fit candidate. Predictions `predictions_p2_107.pkl` beside P2.106's.

### P2.106 Points: train on 2017-18 onward (research only, pre-registered 2026-12-03)

Operator 2026-12-03: "Yes, go ahead" (loaders and pre-registration after the P2.105 backfill). P2.101-P2.104: two or three training
seasons cannot teach the model the current scoring level; in 2023-24/2024-25 conversion and scoring moved in opposite directions.
Over 2016-17..2022-23 they rose together: shooting % 9.0 to 10.1, points per skater-game 0.405 to 0.469. Older seasons give the
trees the range and the relationship. Extends `research_nhl_points_mem_role_lineup.py`.

- Rows: `frames()` (2023-24 onward, unchanged) plus `frames_pre2023()`: 300,376 player-games 2016-17..2022-23 through the same
  feature path (history from those seasons only, so 2023-24+ rows do not change). Labels are boxscore goals and assists (P2.105
  parity 99.97% / 99.82%). PP TOI comes from the stats API (the source of record, as 2023-24+). Attempts follow the live seeder's
  rule. Component inputs are recomputed with those seasons' own prior-season and league tables (2015-16 totals from the stats API,
  `skater_totals_season=20152016.csv`). Input means run on into 2023-24 (2022-23 own rate 0.483, assist rate 0.303; 2023-24 0.483,
  0.302). MRL inputs (`mrl_inputs_pre2023`: the SOG frame path on the backfill logs, play-by-play and shifts) cover 99.6-99.8% of
  rows from 2017-18. 2016-17 has none (the SOG frame needs about 180 days of history), so 2016-17 is history only and training
  starts in 2017-18.
- Arms, PROD_MRL recipe (goals + assists HGB, fill zero, production hyperparameters unchanged):
  - BASE: as now (fit 2023-24 + 2024-25; 2023-24..2025-26 for the 2026 window).
  - LONG: fit from 2017-18 through the same last season.
  - LONG_NOCOVID: LONG without 2019-20 (cut short) and 2020-21 (56 games, empty arenas).
- Windows: 2025-10..12 and 2026-01..04 (fit through 2024-25), 2026-10..11-30 (fit through 2025-26). Forward check: fit through
  2023-24, test 2024-25 (BASE = 2023-24 only).
- Printed: expected vs actual goals and assists by test month, all arms. Which inputs the long fit leans on (permutation drop on
  one test window) is printed beside it.
- Success (stated before running): LONG (or LONG_NOCOVID) beats BASE on Poisson log loss of points by more than 2 SE in both
  2025-26 windows and is not worse in 2026; expected goals and assists move toward actual in every test month; the forward check does
  not over-shoot. Then the market gap at 0.5, 1.5 and 2.5 and the full EV band grid at the best 1 pm price (negative bands
  included), October and November 2026, all books and the four. A consistent direction short of 2 SE is a lean. Known limit:
  hyperparameters stay at production's (100 iterations, 15 leaves) for a like-for-like comparison, though four times the rows may
  support more. A tuning arm would be a later, separate test. Nothing changes in production or the shadows without the operator.
- Result 2026-12-03: does NOT meet the full success bar. LEAN for LONG_NOCOVID: better log loss in all four windows, two beyond 2 SE.
  The level moves partly toward actual, but it over-shoots one season forward and barely moves in 2026-27.
  - Log loss minus BASE x1000 (2024-25 forward | 2025-10..12 | 2026-01..04 | 2026-10..11-30): LONG -2.07 (0.51) | -0.51 (0.53) |
    -1.46 (0.50) | -0.50 (0.47); LONG_NOCOVID -2.21 (0.50) | -0.93 (0.55) | -1.86 (0.51) | -0.78 (0.46). The bar needed 2 SE in both
    2025-26 windows; October-December is 1.7 SE.
  - Level, points per game expected vs actual: 2025-26 closer every month except April (October BASE 0.439, LONG_NOCOVID 0.459,
    actual 0.470; January 0.441 / 0.453 / 0.474; April 0.445 / 0.444 / 0.466). 2026-27 barely moves (November 0.450 / 0.455 /
    0.469). The forward check over-shoots: 2024-25, a lower-scoring season, November 0.452 / 0.466 / 0.436 and January 0.446 /
    0.456 / 0.421. BASE on 2023-24 alone was right on level that season. The long fit carries an average of the older seasons'
    level, not this season's.
  - Market gap (log loss minus market x1000): 0.5 BASE +5.8, LONG +5.9, LONG_NOCOVID +5.3; 1.5 +2.7 / +2.1 / +2.0; 2.5 +6.8 / +3.5 /
    +4.2.
  - EV 0+ ROI Oct+Nov: all books BASE -2.4, LONG -3.5, LONG_NOCOVID -2.9; four books -3.9 / -3.7 / -3.5. Full band grid printed by
    `tmp/roi/pts_long_grade.py`; predictions `predictions_p2_106.pkl`.
  - What the long fit leans on (permutation drop x1000, 2026 window): assist_rate 9.1, goal_rate 6.8, mean_toi_last10 2.6,
    own_rate_k30 2.2, mean_pp_toi_last10 1.7, then MRL points memory about 0.5 each.
  - Reading: the older seasons improve the model's shape (the largest consistent Points log-loss gain after P2.96), and leaving
    out the COVID seasons helps in every window. They do not fix the 2026-27 level, which is above every training season, as
    P2.103 found. Money is not better on all books. The fixed hyperparameters work against the long fit (four times the rows),
    so a tuning arm on LONG_NOCOVID is the fair next test before any shadow.

### P2.105 Points: backfill 2016-17..2022-23 for training (data plan, awaiting operator go-ahead, 2026-12-02)

Operator 2026-12-02: "Older seasons first" (after P2.104: two or three training seasons teach the wrong sign on conversion;
shooting % rose 9.0 to 11.1 from 2016-17 to 2025-26). Backfill before any model build ([backfill before build]).

- Inventory (read-only, 2026-12-02): the database holds 2023-24 onward only (`nhl.games`, `nhl.skater_game_logs_raw`: 2023 1,312
  games, 2024 1,312, 2025 1,306, 2026 444). Labels for 2023-25 come from the frozen frame; 2022-23 exists only as season totals
  (`points_official_outcome_restoration/2026-11-01_skater_season_totals`). The play-by-play and shift caches
  (`sog_hgb_count_model/pbp_inputs_2026-12-01`, 148 MB) start in 2023-24.
- Source check (2016-17, 2017-18 and 2020-21 games): the official feeds return the boxscore (goals, assists, points, SOG, TOI,
  shifts, position; no PP TOI), play-by-play (shots, misses, blocks, goals, faceoffs, penalties) and shift charts (750-860 rows a
  game). PP TOI must be rebuilt from shifts and penalties: reuse `recover_nhl_historical_pp_toi.py`, the read-only official-source
  PP reconstruction already used for 2023-24 (`pp_toi_historical_recovery_2026-10-16`).
- Scope: regular season 2016-17..2022-23, 8,346 games, three requests each (about 25,000), public feeds, no paid spend, ordinary
  retries, 4 workers, resumable. Raw responses gzipped in a new dated folder
  `artifacts/analysis/nhl/points_pre2023_backfill_2026-12-02/` (git-ignored; no existing folder holds pre-2023 raw data); expected
  well under 2 GB. No database writes: older seasons stay in research files.
- Steps:
  1. Fetch and store raw (resumable; skips saved games).
  2. Build player-game logs (TOI, PP TOI, SOG, attempts, goals, assists, position, team, home/away) in the shape of
     `skater_game_logs_raw`.
  3. Parity gate: run the same build on 2023-24 and compare with the database. Goals, assists and SOG must match 99%+ of
     player-games; TOI within 0.1 min on 99%; PP TOI within 0.25 min on 95%. Stop on failure.
  4. Extend the Points frame loaders to read the files for pre-2023 seasons (production inputs and P2.96 MRL inputs through the same
     rebuild path).
- Then a separate pre-registered study (P2.106): PROD_MRL trained on 2016-17..2024-25 against 2023-24..2024-25, the same test
  windows, P2.101-P2.104 grading. COVID seasons (2019-20 cut short, 2020-21 56 games in empty arenas) are kept and flagged, with an
  arm that leaves them out.
- Status 2026-12-02 (operator: "Yes, start it"): steps 1-3 DONE, PARITY PASS; step 4 open.
  - Raw: 8,346 games 2016-17..2022-23 plus 1,312 for 2023-24 (parity), boxscore + play-by-play + shift charts, 307 MB, in
    `artifacts/analysis/nhl/points_pre2023_backfill_2026-12-02/raw/` (2019-20: 1,082 played, 189 never played). Fetch:
    `backend/nhl/scripts/backfill_nhl_points_pre2023_raw.py`.
  - PP TOI source changed from the plan. The shift-chart reconstruction failed parity (2023-24: 75% of games reconcile, 80% of rows
    within 0.25 min; it is the method P2.45 found under-credits the top unit). PP TOI now comes from the source of record, the
    stats API `skater/timeonice` `ppTimeOnIce` (plus ev and sh time), fetched per date: 1,359 dates. That API returns at most
    100 rows per request whatever `limit` says, and pages are unstable without a sort; the fetch now pages with a fixed sort.
    Checked: 0 duplicate and 0 missing rows against each date's total. The shift reconstruction is kept as
    `pp_toi_shift_minutes` for reference.
  - Logs: `.../logs/season=YYYY.pkl` (shape of `skater_game_logs_raw`, plus position and ev/sh time). Builder:
    `backend/nhl/scripts/build_nhl_points_pre2023_logs.py`.
  - Parity, 2023-24 built from raw vs database (goals and assists vs the official outcomes, since the database holds none for
    2023-24), 47,084 player-games: goals 99.97%, assists 99.82%, SOG 99.95% exact; TOI 100% within 0.1 min; PP TOI 100% within
    0.25 min (means 1.3794 both). 137 boxscore player-games have no database row. Shot attempts 95.3% exact; the built count is
    2.5% higher (3.38 vs 3.30), a definition difference to settle before `attempts_d10_per60` is built for older seasons.
  - League totals from the built logs match the NHL team summaries: goals per team-game 2.73 / 2.93 / 2.98 / 2.98 / 2.90 /
    3.11 / 3.14, shooting % 9.02 / 9.17 / 9.48 / 9.49 / 9.67 / 9.82 / 10.06 (2016-17..2022-23). Points per skater-game 0.405 /
    0.437 / 0.444 / 0.442 / 0.432 / 0.465 / 0.469; PP minutes 1.32-1.40.
  - Attempts settled 2026-12-03: the builder uses the live seeder's rule (`points_attempts_source.reconcile_attempts_per_skater`,
    P2.37). It matches the stored 2023-24 attempts on 95.9% of rows (gate 95%, PASS); the stored 2023-24 values came from an earlier
    source and run 2.2% lower.
  - Step 4 DONE 2026-12-03: `frames_pre2023()` and `mrl_inputs_pre2023()` in `research_nhl_points_mem_role_lineup.py` (caches
    `frames_pre2023.pkl`, `events_pre2023.pkl`, `mrl_pre2023.pkl`). Details under P2.106.

### P2.104 Points: conversion-aware inputs (research only, pre-registered 2026-12-02)

Operator 2026-12-02: "Pre-register a test of conversion-aware inputs next." P2.103: league points per SOG rose 0.272 / 0.285 /
0.298 / 0.309 (2023-24..2026-27) while shots per 60 fell 10%. The same input scores 5-8% more now than in 2023-24, and trees
cannot predict above the conversion they trained on. League context, NHL stats API team summaries (regular season, all teams):
shooting % 8.9-9.0 in 2013-14..2015-16, 9.0 / 9.2 / 9.5 / 9.5 in 2016-17..2019-20, 9.7 / 9.8 / 10.1 / 10.2 / 10.7 / 11.1 in
2020-21..2025-26. Goals per team-game 2.67 (2015-16) to 2.98 (2018-19) with shots also rising (29.7 to 31.5); since 2022-23 shots
fall (31.2 to 27.8) and goals hold (3.14 / 3.08 / 3.01 / 3.08). The 2016-19 rise came with more shots; the current one comes from
conversion. Shooting % has risen nine seasons in a row; after 2005-06 it fell from 10.1 to 8.9 over eight seasons, so the trend
can turn. Searched first: P2.101 LVL (league goals and assists per game, failed), P2.46 / P2.102 REL (shots relative to the league
mean, failed), P2.39 `research_nhl_points_hgb_month_end_refit.fit_offset` (Poisson GLM base times an HGB multiplier; the GLM part
can carry a level beyond the training range). Reused, not rebuilt. Extends `research_nhl_points_mem_role_lineup.py` (same frames,
windows and P2.96 inputs).

- League conversion to date (strictly prior; season-to-date after 7 slates, else the previous season's value, as P2.46
  `add_relative`): `lg_pts_per_sog`, `lg_sh_pct`, `lg_ast_per_goal`.
- Arms (base PROD_MRL, goals + assists HGB, fill zero):
  - XPTS: shot-volume inputs restated as points at today's conversion. `d10_sog_per60`, `sog60_hl10/30/80` and `lm_sog60`
    multiplied by `lg_pts_per_sog`; `team_d10_sf_per_game` multiplied by `lg_pts_per_sog`. The rest unchanged.
  - XPTS_LG: XPTS plus the three league conversion inputs.
  - GLM_CONV: P2.39 `fit_offset` structure on PROD_MRL inputs plus log `lg_pts_per_sog` (the GLM part can extrapolate the
    level). Totals, not goals + assists apart, as P2.39.
- Printed first: the three league inputs by season and month (training vs test range).
- Success (stated before running), each arm against PROD_MRL: better Poisson log loss of points by more than 2 SE in both
  2025-26 windows and not worse in 2026; mean expected goals and assists move toward actual in every test month; one season
  forward (fit 2023-24, test 2024-25) it does not add a miss in the other direction. Then the market gap at 0.5, 1.5 and 2.5 and the
  full EV band grid at the best 1 pm price (negative bands included), October and November 2026, all books and the four. A
  consistent direction short of 2 SE is a lean. GLM_CONV learns its level coefficient from data; no fixed level step
  (that would need operator approval). Nothing changes in production or the shadows without the operator.
- Result 2026-12-02: FAILED, all three arms. Log loss minus PROD_MRL x1000 (2024-25 one season forward | 2025-10..12 | 2026-01..04 |
  2026-10..11-30): XPTS +0.21 (0.34) | +0.66 (0.43) | +0.38 (0.38) | +0.24 (0.40); XPTS_LG +10.08 (1.02) | +2.42 (1.08) | +6.47 (1.24) |
  +0.10 (0.44); GLM_CONV +6.15 (0.88) | +5.74 (1.72) | +12.07 (2.12) | +3.07 (0.80). Expected points barely move with XPTS (November 2026
  0.451 vs PROD_MRL 0.450, actual 0.469). XPTS_LG swings month to month, splitting on the league level (February-April 2026 0.35-0.42
  vs actual 0.46-0.47). Against the market at 0.5: PROD_MRL +5.8, XPTS +5.5, XPTS_LG +5.3, GLM_CONV +9.0. EV 0+ ROI Oct+Nov, all books
  -2.4 / -2.8 / -2.4 / -3.2; four books -3.9 / -3.7 / -3.5 / -3.5. Full band grid printed by `tmp/roi/pts_conv_grade.py`;
  predictions `predictions_p2_104.pkl`.
  Why: the GLM learned a NEGATIVE coefficient on league conversion (-0.35 / -0.56 / -0.56 / -0.21). In the training seasons, conversion
  and scoring moved in opposite directions (2023-24 points per SOG 0.272 with 0.459 points per game; 2024-25 0.285 with 0.449), because
  shots fell faster than conversion rose. Two or three seasons cannot teach the model that higher conversion means more points. Within
  a season the season-to-date value is noisy early on. Restating shots at today's conversion (XPTS) leaves the level unchanged, because
  the player's own scoring rates already carry the level and the trees lean on them. Reading: no input form tried (P2.100-P2.104) lets
  the trees reach the current scoring level. What is left is a level step (league points per game to date over the training
  mean, P2.46 REL_LEVEL), which needs operator approval, or more training seasons that span the conversion trend (pre-2023 data).

### P2.103 Points: what makes the miss grow with time, and where the model learned low scoring (diagnostic, pre-registered 2026-12-02)

Operator 2026-12-02: "let's take a step back and understand exactly what is causing the miss as time advances and where the model
learned low scoring." Known (P2.46, P2.99-P2.102): the recipe is about right inside its own seasons (alternate weeks -0.9% assists)
and low forward in time (-1.6% one season on, -3.4% 2025-26, -4.4% 2026-27). Shots per 60 fell each season while points did not.
Matching every input to training leaves half the 2026 miss. No age in `nhl.players`, so experience stands in. Read-only. Scratch
`tmp/roi/pts_time_miss.py`; frames and inputs from `research_nhl_points_mem_role_lineup.frames()`; PROD recipe; logs via
`research_nhl_sog_hgb_count_model.pull()`.

- (1) League conversion by season, 2023-24..2026-27: points, goals and assists per skater-game, per 60, per shot on goal
  (shooting %), assists per goal, PP goals' share. Shows whether scoring per shot or per minute rose while volume fell.
- (2) Same input, different season: actual points per game in fixed bins (pooled deciles) of the main inputs
  (`player_points_last10`, `own_rate_k30`, `assist_rate`, `goal_rate`, `d10_sog_per60`, `mean_toi_last10`, `mean_pp_toi_last10`),
  by season. A bin that scores more in later seasons is where the model learned a rate that is now low.
- (3) Who carries the forward miss (fit 2023-24 + 2024-25, test 2025-26; fit three seasons, test 2026-27): shortfall (actual minus
  expected, goals and assists) by player cohort: in the training seasons or new; experience (seasons seen since 2022-23); change
  in the player's own points per game from last season (improvers / steady / decliners); forward / defence; PP unit.
  Share of the total shortfall per cohort.
- (4) Lag check: the same split fitted on 2023-24 predicting 2024-25 (one season forward), to see whether the cohort pattern repeats
  and grows with the gap.
- Reading fixed first: name the cohort(s) or input relationships that carry most of the forward miss. A cause counts as
  established when it accounts for most of the shortfall in both test seasons and repeats one season forward (4). Descriptive
  only; no model change, rule or calibration.
- Result 2026-12-02: the cause is a steady rise in scoring per shot. Each input is worth more points every season, and the
  model learned each input's value in 2023-24 and 2024-25, the lowest-conversion seasons.
  (1) League, 2023-24 / 2024-25 / 2025-26 / 2026-27: SOG per 60 6.12 / 5.72 / 5.61 / 5.51 (-10%); shooting % 10.2 / 10.6 / 11.1 /
  11.4; points per SOG 0.272 / 0.285 / 0.298 / 0.309 (+13%); assists per goal 1.667 / 1.682 / 1.687 / 1.696; points per game 0.459 /
  0.449 / 0.461 / 0.468; ice time and PP minutes per game flat. Volume fell and conversion rose by more.
  (2) Same input, later season (October-November only, so the window matches; points per game at pooled-decile weights):
  shots per 60 0.447 / 0.454 / 0.469 / 0.485; team shots 0.446 / 0.454 / 0.460 / 0.483; own rate 0.445 / 0.457 / 0.466 / 0.468;
  assist rate 0.445 / 0.459 / 0.464 / 0.470; goal rate 0.452 / 0.457 / 0.461 / 0.468; PP minutes 0.449 / 0.462 / 0.465 / 0.477. The
  same value scores 5-8% more in 2026-27 than in 2023-24, rising in order each season. The exception is last-10 points, where the
  same value scores less over time (0.485 / 0.469 / 0.458 / 0.427): a hot ten-game run carries less forward than it did.
  (3) Who carries it: players already in training (92-96% of the shortfall), forwards (90-96%), and in 2025-26 and 2026-27
  the 2.5+ PP-minute players (63% and 57%). One season forward (2024-25) the PP group was over-predicted (-55%), so the PP share
  grows with the gap. New players, rookies and new teams are small (4-8%). Improvers are under-predicted more than decliners are
  over-predicted even inside the training seasons, so the model's lag does not explain the forward miss.
  Checked: `player_points_last10` restarts each season (matches a this-season-only recount 99.3-100% of rows in every season),
  built the same way throughout; no construction error. Reading: inputs do not read low (P2.102); the points each input is
  worth has risen. Trees cannot predict above the conversion they saw (2026-27 points per SOG 0.309 is above every training season,
  at most 0.298). A model-side fix has to let the value per input follow the current conversion. Candidates: inputs in expected-points
  terms (shots x this season's league points per SOG to date), or a structure that carries a level (GLM offset, P2.39). Not tested
  here. Scratch `tmp/roi/pts_time_miss.py`, output `tmp/pts_time_miss.log`.

### P2.102 Points: which inputs read lower out of sample (diagnostic plus one input fix, research only, pre-registered 2026-12-02)

Operator 2026-12-02: "Yes, pre-register it." P2.101: the model matches its training mean in sample (assists 0.2839) but predicts
0.2792 for 2025-26 against 0.2891 actual, so the inputs read lower on new-season rows. Searched first: P2.46 (2026-11-16) found the
same pattern on the older model: shot-volume inputs fell season over season while scoring did not (SOG per 60 last 10
6.14 / 5.72 / 5.63 / 5.60), and its REL fix (`research_nhl_points_minutes_scaling.add_relative`: `d10_sog_per60`,
`attempts_d10_per60`, `team_d10_sf_per_game` divided by the league mean of earlier slates this season) gained a little and
"barely lifted the level"; "the rest is open". REL was never tried with the P2.96 inputs, whose SOG memory inputs (`sog60_hl*`,
`lm_sog60`) carry the same shot volume. Reused here, not rebuilt. Extends `research_nhl_points_mem_role_lineup.py`.

- Shortfall: actual minus expected goals and assists per row, PROD and PROD_MRL, each test window (2025-10..12, 2026-01..04,
  2026-10..11-30).
- (A) Attribution: on test rows, map one input group at a time onto the training rows' distribution (quantile mapping, forwards
  and defence apart) and re-predict with the same fitted model; report how much of the shortfall each group closes, goals and
  assists apart. Groups: shot volume (P2.46 three plus `sog60_hl10/30/80`, `lm_sog60`, `att_share`); ice time (`mean_toi_last10`,
  `mean_pp_toi_last10`, `toi_*`, `pp_*`); points history (`player_points_last10`, `current_season_*`, `own_*`, `goal_rate`,
  `assist_rate`, `pts60_*`, `lm_pts60`); the rest. Also printed: each input's mean, training vs test. Descriptive only.
- (B) Fix: PROD_MRL_REL, PROD_MRL with the P2.46 relative shot inputs, plus the SOG memory inputs `sog60_hl*` and `lm_sog60`
  divided the same way (the league mean of earlier slates this season), if (A) shows shot volume closes a material part.
- Success for (B) (stated before running): beats PROD_MRL on Poisson log loss of points by more than 2 SE in both 2025-26 windows
  and is not worse in 2026, and its expected goals and assists move toward actual in every test month. Then the market gap at 0.5,
  1.5 and 2.5 and the full EV band grid (negative bands included), October and November 2026, all books and the four. A consistent
  direction short of 2 SE is a lean. Quantile mapping in (A) is a diagnostic, never a model or calibration step. Nothing changes in
  production or the shadows without the operator.
- Result 2026-12-02: shot volume is NOT the cause now; (B) FAILED. (A) Shortfall per row, assists (goals), PROD_MRL, as fitted |
  shot volume mapped | all inputs mapped: 2025-10..12 0.0115 (0.0045) | 0.0110 (0.0038) | 0.0025 (-0.0016); 2026-01..04 0.0130
  (0.0072) | 0.0133 (0.0064) | 0.0080 (0.0045); 2026-10..11-30 0.0126 (0.0060) | 0.0122 (0.0056) | 0.0063 (0.0033). Shot volume closes
  at most 5% of the assists shortfall. Ice time closes nothing. Points history closes most of it only in 2025-10..12 (0.0046), and
  nothing in the other two windows. That is the season-to-date counts: test rows in October-December sit early in a season (games
  prior 16 vs 33 in training), so it is a window effect, not drift. "Rest" closes about 40% in both 2026 windows on PROD_MRL
  (0.0077, 0.0077) but nothing on PROD, which has the same shortfall. Even with every input mapped onto training, about half the
  assists shortfall stays in both 2026 windows. Players score more than training players with the same inputs. Input means,
  2025-10..12 vs training: shots per 60 -4.4%, team shots -6.5%, P2.96 SOG memory -1.7 to -2.4%, minutes and points rates within
  2%. (B) PROD_MRL_REL minus PROD_MRL x1000: +0.48 (0.40), +0.06 (0.35), +0.16 (0.45); expected assists unchanged (November 2026
  0.283 vs 0.296 actual); market gap at 0.5 +5.5 vs +5.8; EV 0+ ROI Oct+Nov all books -3.4 vs -2.4, four books -4.4 vs -3.9.
  Reading: the remaining miss is a scoring rate per input that the trees cannot reach from three training seasons (P2.101 LVL
  could not use the league level either). Moving the level up means a level step (league points per game to date over the
  training mean, P2.46 REL_LEVEL). P2.46 recorded that as measurement only, needing operator approval; it is not tested here.
  Attribution `artifacts/analysis/nhl/points_mem_role_lineup_2026-12-02/p2_102_attribution.csv`, predictions
  `predictions_p2_102.pkl`, grading `tmp/roi/pts_rel_grade.py`. `research_nhl_points_minutes_scaling.add_relative` takes an
  optional column list (default unchanged).
- Training-mistake check 2026-12-02 (operator: "was there a mistake made when training the model?"; PROD recipe, read-only):
  within the training seasons the recipe is close to unbiased. Fit on alternate weeks of 2023-24 + 2024-25 and predict the
  other weeks: goals -0.7%, assists -0.9%; by predicted tenth, predicted vs actual within 0.01 except the ninth (0.739 vs 0.783)
  and top (1.024 vs 0.995). Forward in time it falls short: 2023-24 fit predicting 2024-25 assists -1.6% (goals -0.4%);
  backwards, 2024-25 predicting 2023-24, +0.6%; 2025-26 -3.4%; 2026-27 -4.4%. No sign of a fitting or labelling error. The miss
  appears and grows when predicting later seasons. A fit on October-December only breaks on January-April (goals -17%) because
  season-to-date counts leave their training range; production fits on full seasons, so this does not apply to it.

### P2.101 Points: fit the model to the current scoring level (research only, pre-registered 2026-12-02)

Operator 2026-12-02: "Yes, pre-register it." P2.99 found the Points model low on every row of every test month, assists more than
goals (October-November 2026: assists 0.281-0.283 expected vs 0.294-0.296 actual; goals 0.167-0.168 vs 0.173-0.175; the same in
every month of 2025-26), and 84% of the 0.5 gap on lines where the model sits below the market. Model-side fix, not a calibration
layer. Searched first: `points_component_features.league_rates` (prior full-season league goals, assists and points per game,
used to shrink `goal_rate` / `assist_rate`) exists; no in-season trailing league rate and no season weighting in Points training.
Extends `research_nhl_points_mem_role_lineup.py` (same frames, windows, P2.96 inputs, fill-zero recipe).

- Base: PROD_MRL (P2.96).
- LVL: PROD_MRL plus `lg_goals_pg` and `lg_assists_pg`: league goals and assists per skater-game over the 400 regular-season games
  before the slate date (strictly prior; crosses into the previous season early in a season). Reuses `league_rates`' per-game
  definition.
- RECENT: PROD_MRL inputs, training rows weighted 0.5 per season back from the newest training season (1, 0.5, 0.25).
- LVL_RECENT: both.
- Also printed first: league goals and assists per skater-game by season, 2023-24..2026-27, to show whether the level moved.
- Success (stated before running): an arm beats PROD_MRL on Poisson log loss of points by more than 2 SE in both 2025-26 windows and
  is not worse in 2026; and its mean expected assists and goals move toward actual in every test month. Then log loss against the
  market on Points 0.5, 1.5 and 2.5, and the full EV band grid at the best 1 pm price (negative bands included), October and
  November 2026, all books and the four. A consistent direction short of 2 SE is a lean. Known limit: LVL varies only a little
  across three training seasons, so the trees may barely use it; RECENT does not depend on that. Nothing changes in production or
  the shadows without the operator.
- Result 2026-12-02: FAILED; no arm helps and none fixes the level. Log loss minus PROD_MRL x1000 (2025-10..12 | 2026-01..04 |
  2026-10..): LVL +0.42 (0.26) | +0.22 (0.31) | +0.04 (0.31); RECENT +1.03 (0.34) | +0.88 (0.37) | +0.00 (0.42); LVL_RECENT +1.18
  (0.35) | +0.17 (0.38) | +0.14 (0.46). Expected assists stay low in every month (November 2026: actual 0.296, PROD_MRL 0.283, LVL
  0.284, RECENT 0.285, LVL_RECENT 0.283). Against the market at 0.5: PROD_MRL +5.8, LVL +6.1, RECENT +5.2, LVL_RECENT +5.3. EV 0+ ROI
  Oct+Nov, all books: -2.4, -2.8, -2.9, -3.4; four books -3.9, -4.3, -2.8, -3.5. Full band grid printed by
  `tmp/roi/pts_level_grade.py`; predictions `predictions_p2_101.pkl`.
  League level moved little (assists per skater-game 2023-24 0.2866, 2024-25 0.2818, 2025-26 0.2892, 2026-27 0.2945), less than the
  miss. Check after the run: fitted on 2023-24 + 2024-25, the model matches its training mean exactly in sample (assists 0.2839 vs
  0.2839, goals 0.1694 vs 0.1694) but predicts 0.2792 assists and 0.1653 goals for 2025-26 against 0.2891 and 0.1712 actual. The
  predictions fall below the training mean on a season the league scored more in, so the inputs read lower out of sample than in
  training (input drift), not a scoring-level change. Next diagnostic: which inputs differ between training and test rows and push
  the out-of-sample prediction down.

### P2.100 Points: let the model handle missing inputs instead of reading them as zero (research only, pre-registered 2026-12-02)

Operator 2026-12-02: "Yes, start both" (with P2.99). The Points recipe fills every missing input with 0 before fitting and scoring
(`research_nhl_points_hgb_month_end_refit.x_matrix`, scorer `fillna(0)`), so a player without recent games reads as scoring at a zero
rate, and 2023-24 rows read the P2.96 inputs as zero; SOG's HGB takes missing values natively. Extends
`research_nhl_points_mem_role_lineup.py` (same frames, windows and training).

- Arms: PROD and PROD_MRL as P2.96 (fill zero), and PROD_NA and PROD_MRL_NA: same inputs, scaler and HGB settings, missing values left
  missing (the attempts imputation kept, as production).
- Success (stated before running): PROD_MRL_NA beats PROD_MRL on Poisson log loss of points by more than 2 SE in both 2025-26 windows
  and is not worse in 2026; then log loss against the market on Points 0.5 and the full EV band grid at the best 1 pm price, October
  and November 2026, all books and the four. A consistent direction short of 2 SE is a lean. A live version would need the scorer
  to keep missing values (production unchanged without the operator).
- Result 2026-12-02: FAILED; keep filling with 0. PROD_MRL_NA minus PROD_MRL x1000: -0.08 (0.41) 2025-10..12, +0.51 (0.47)
  2026-01..04, +0.41 (0.46) 2026-10..11-30 (worse in two of three). On PROD alone, leaving values missing is a small consistent
  lean (-0.27 (0.25), -0.28 (0.30), -0.53 (0.34)) that disappears once the P2.96 inputs are in. Against the market at 0.5
  (n 6,813): PROD +7.7, PROD_NA +7.4, PROD_MRL +5.8, PROD_MRL_NA +6.2. EV 0+ ROI, Oct+Nov, all books: PROD -3.9, PROD_NA -3.9,
  PROD_MRL -2.4, PROD_MRL_NA -4.1; four books -4.8 / -4.9 / -3.9 / -4.1. Full band grid (negative bands included, Oct, Nov and both,
  all and four books) printed by `tmp/roi/pts_na_grade.py`; no band changes the reading. Predictions
  `artifacts/analysis/nhl/points_mem_role_lineup_2026-12-02/predictions_p2_99_p2_100.pkl` (goals and assists stored apart).

### P2.99 Points: where the improved model still trails the market (diagnostic, research only, pre-registered 2026-12-02)

Operator 2026-12-02: "Yes, start both." Points research targets the model (operator: "focused on the market side and not how to
improve the model"). P2.96's PROD_MRL closes about a quarter of the 0.5 gap; this locates the rest so the next input is aimed at it.
Scratch `tmp/roi/pts_gap.py`; predictions from P2.96's script (2026-10..11-30 window, goals and assists stored apart).

- Rows: Points 0.5 two-sided lines (1 pm median no-vig, 2+ books), 2026-10-10..11-30, joined to PROD and PROD_MRL.
- Gap = model log loss minus market log loss, x1000, with SE by slate, by segment: forward / defence; expected points band (stars);
  role change (P2.96 `toi_up` and `pp_up` quartiles); ice time band; PP time last game (none / some / PP1-level); players with no NHL
  history last season; new team this season; side the model leans against the market (Over / Under).
- Bias beside it: actual against expected goals and assists apart, by the same segments (which component misses).
- Reading fixed first: a segment is a target if its gap per row is above the overall gap by 2+ SE or it holds a large share of the
  total gap; the report names the largest and what input would address it. Descriptive only; no rule or model change.
- Result 2026-12-02: the gap is a LEVEL miss, not a segment. The model expects too few points, mostly assists. On the 0.5 lines
  (n 6,813, 50 slates) the mean expected points are 0.623 for PROD_MRL, 0.656 for the market and 0.670 actual; gap PROD +7.7 (1.3),
  PROD_MRL +5.8 (1.2). 84% of the PROD_MRL gap sits where the model is below the market (Under lean, +7.3; Over lean +2.8), and there
  players beat the model by +0.034 goals and +0.061 assists per game. On every row of every test window the model is low:
  assists 0.281 expected vs 0.294 actual in October 2026 and 0.283 vs 0.296 in November; 0.273-0.282 vs 0.278-0.298 in every
  month of 2025-26. Goals are low by less (0.168 vs 0.175, 0.167 vs 0.173). No segment is 2 SE above the overall gap. The largest
  shares: PP1-level last game 49% (assists +0.046), expected 0.80+ stars 38% (+9.5, assists +0.052), `toi_up` top quartile 38%
  (+8.7), 21+ minutes (assists +0.063). Small groups with large gaps: no NHL games last season (n 214, +15.1, goals +0.105),
  no PP last game (n 827, +10.3). Forwards +6.5, defence +3.6, new team +6.7 (same as the rest).
  Next input (model side, not a calibration layer): the scoring level the model is fitted to. Candidates: this season's league
  points or assists per game to date as an input, or weighting recent seasons in training. Then assists for top-unit and
  top-minute players (their teammates' finishing). Scratch `tmp/roi/pts_gap.py`.

### P2.98 Skip plays the market moved 1+ point against, SOG and Points (forward test, pre-registered 2026-12-02)

Operator 2026-12-02: "Yes, count it forward for points in SOG." Rule from P2.86 (SOG, reversed between months) and P2.97 (Points,
held in both months, lean). Counted only on slates neither study saw: SOG from 2026-12-01, Points from 2026-12-02 (12-01 was in P2.97).
Points "toward 3+" is counted beside it. Same definitions and plays as P2.97 (EV 0+, best 1 pm price, 2+ other two-sided books).
Run `./bin/python tmp/roi/toward.py <last graded slate>` (also P2.90).

- Success (stated before running), each market, all books: the skipped group (moved against 1+) loses more than the kept group, and
  kept ROI is above all-play ROI, judged at the 2026-12-31 review; four books reported beside it. A consistent direction short of
  2 SE is a lean. Nothing changes in searches without the operator.
- Status 2026-12-02: RUNNING. SOG 12-01 (not judged): skip +10.8 n26, kept +8.9 n135. Points starts with 12-02.

### P2.97 Points skip layers: market moves and players whose plays keep losing (research only, pre-registered 2026-12-02)

Operator 2026-12-02: "Test the points skip layers next." The two SOG skip layers (P2.86/P2.90 market movement, P2.95 player record)
applied to Points with the same definitions; neither was looked at for Points before, so October-November 2026 is unseen for Points.
Scratch `tmp/roi/pts_skip.py`; data `tmp/roi/toward_p.pkl` / `toward_bands.pkl` (10-01..12-01), Points movement lines rebuilt with
`tmp/roi/move.py`'s rule on the Points markets.

- Plays: every Points line and side at the best 1 pm price where 2+ other books quote both sides, published model, EV 0+; all books
  (primary) and the four. By month, line and side; SE by slate.
- (A) Movement (P2.86 definition): market P(our side) at 1 pm minus the first two-sided capture that day, points. Rules: skip "moved
  against 1+" (P2.86); keep only "moved toward 3+" (P2.90).
- (B) Player record (P2.95): skip when the player has 5+ earlier EV 0+ Points plays this season with ROI below 0.
- Success, each rule (stated before running): the skipped group loses more than the kept group in both October and November, all
  books, and kept ROI is above all-play ROI in both months (for "toward 3+": the kept group beats the rest in both months). A
  consistent direction short of 2 SE is reported as a lean. Search list unchanged without the operator.
- Result 2026-12-02: (A) "moved against 1+" PASSES in direction (LEAN, under 2 SE each month); "toward 3+" weak lean (few plays);
  (B) player record FAILED (reversed). 16,406 Points lines with movement; every EV 0+ play has it. EV 0+, all books (skip | keep, all):
  Oct against 1+ -8.3 (7.0) n371 | -1.4 (2.2) n3,854, all -2.0; Nov -6.1 (3.3) n969 | -0.3 (2.2) n5,281, all -1.2; Dec 12-01 -20.4 n49 |
  -1.4 n256. Four books Oct -5.7 | -3.4, Nov -6.9 | -2.1, Dec -19.1 | +1.1. By movement band, Oct+Nov: against 3+ +18.0 (14.0) n93,
  against 1-3 -9.0 (3.1) n1,296, flat -1.3 (1.6) n8,310, toward 1-3 +2.8 (3.8) n1,012, toward 3+ +11.4 (10.5) n69: the loss sits in
  1-3 point moves against (2.4 SE below flat), not in the largest ones. Toward 3+ vs rest: Oct -1.7 n26 vs -2.0, Nov +21.2 (11.8) n41 vs
  -1.4. Player skip: Oct -1.7 vs keep -2.2, Nov -1.0 vs -1.5 (skipped did better; correlation of earlier ROI with result 0.00).
  Kept Points plays still lose (Oct -1.4, Nov -0.3); by line and side, Oct+Nov, 0.5 Over without the against-1+ plays +3.6 (2.8)
  n1,855. Unlike SOG (P2.86, reversed between months), Points plays the market moved against lost in both months and on 12-01.
  Scratch `tmp/roi/pts_skip.py`, lines `tmp/roi/pts_move_lines.pkl`. Nothing changes in searches without the operator.

### P2.96 Points: memory, role and lineup inputs (research only, pre-registered 2026-12-02)

Operator 2026-12-02: "Memory, role, lineup" (first Points test after SOG closed; the SOG versions, P2.74 and P2.82, gave SOG its
largest gain). Points trails the market by about 7 x1000 at 0.5 (11-16..12-01: market 0.6494, production 0.6567, TOTALS_PPU_3S 0.6539),
and P2.46 traced the gap to role changes. Earlier Points linemate test (P2.39, 11-01: previous-game linemates by own rate on an older
model) found nothing; memory and role were never tried on Points. Script `backend/nhl/scripts/research_nhl_points_mem_role_lineup.py`.

- Frames: production's goals + assists recipe and inputs (`freeze_nhl_points_goals_assists.FEATURES`), rows and labels as the P2.57
  rebuild (training 2023-24 + 2024-25, season 2025-26), plus 2026-27 to 11-30 built by the same path from the database and the
  official outcomes (reconciliation packages).
- Added inputs (MRL): SOG's memory and role (`sog_memory_role.MEM_ROLE`), the shift-chart lineup inputs (`sog_lineup_inputs.LINEUP`),
  points memory (points per 60, decayed half-lives 10 / 30 / 80 games, strictly prior) and linemates' points per 60 (previous game's
  two linemates, their 30-game decayed rate as of tonight).
- Arms: PROD (production inputs) and PROD_MRL. Windows: trained on 2023-24 + 2024-25, tested 2025-10..12 and 2026-01..04; trained on
  2023-24..2025-26 (as TOTALS_PPU_3S), tested 2026-10..11-30.
- Success (stated before running): PROD_MRL beats PROD on Poisson log loss of points by more than 2 SE (by slate) in both 2025-26
  windows and is not worse in 2026; then log loss against the market on Points 0.5 two-sided lines and EV 0+ ROI at the best 1 pm
  price, October and November 2026, all books and the four. A consistent direction short of 2 SE is reported as a lean (operator
  guidance 2026-12-02). Nothing changes in models, shadows or searches without the operator.
- Result 2026-12-02: just short of the bar in 2025-26, clearly better in 2026: a strong LEAN. Rows 2023 47,221 / 2024 46,217 / 2025 47,023 /
  2026 15,659; input coverage 94-100%. Output `artifacts/analysis/nhl/points_mem_role_lineup_2026-12-02/predictions.pkl`, grading
  `tmp/roi/pts_mrl_grade.py`. Poisson log loss of points, PROD_MRL minus PROD x1000 (SE by slate): 2025-10..12 -1.20 (0.63), 2026-01..04
  -0.96 (0.52), 2026-10..11-30 -2.35 (0.69): better in all three, 1.9 / 1.8 / 3.4 SE. Against the market (log loss minus market x1000,
  10-10..11-30): 0.5 PROD +7.8, PROD_MRL +5.8 (closes about a quarter of the gap); 1.5 +4.2 / +3.1; 2.5 +6.1 / +6.8 (n 1,379). EV 0+ ROI
  still negative but better: all books Oct -4.1 / -3.0, Nov -3.8 / -1.9; four books Oct -5.0 / -4.1, Nov -4.7 / -3.8; by line 0.5
  -3.9 / -2.3, 1.5 -3.1 / -1.6. Reading: the SOG memory/role/lineup gain carries to Points and is largest this season, but Points still
  loses at EV 0+. (Correction 2026-12-02, operator: "Points will remain on the search list until it gets improved.") Next candidate (operator's call): a Points shadow with these inputs.
- SHADOW RUNNING (operator 2026-12-02, "Yes, shadow it"): arm `TOTALS_PPU_3S_MRL` (`d4b46203…`) in the Points candidate shadows from
  slate 2026-12-02 (contract "Points candidate shadows"); live inputs `backend/nhl/points_mem_role_lineup.py`, shared with the research
  script. First day: 3 captures scored, inputs on 92% of rows (players without NHL history have none). The Points grader now grades
  each arm on its own rows. Review with the other shadows on 2026-12-31.

### P2.95 SOG: players whose disagreements with the market keep losing (research only, pre-registered 2026-12-02)

Operator 2026-12-02: "And then number two." A skip layer: if our EV plays on a player keep losing, skip his next one (what the
October research did by hand). Not the P2.73 check (a player's recent results against the market, no link to our side). Scratch
`tmp/roi/player_skip.py`; data as P2.73 (`tmp/roi/toward_p.pkl`, 10-01..12-01).

- Plays: every SOG line and side at the best 1 pm price where 2+ other books quote both sides, published model, EV 0+; all books
  (primary) and the four.
- Player record, strictly before the play's slate: his earlier EV 0+ plays this season (any SOG line), count and ROI.
- Rule fixed before running: skip a play when the player has 5+ earlier plays and their ROI is below 0. Also reported, not judged:
  the correlation of earlier ROI with the play's result, and 10+ earlier plays.
- Success (stated before running): skipped plays lose more than kept plays in November (October has little history), with October
  not reversed where it has 5+ earlier plays, all books; and kept-play ROI above all-play
  ROI. A consistent direction short of 2 SE is reported as a lean (operator guidance 2026-12-02). Nothing changes in searches without
  the operator.
- Result 2026-12-02: LEAN (direction met everywhere, under 2 SE), with a caution: no sliding scale. Scratch `tmp/roi/player_skip.py`.
  EV 0+, skip = 5+ earlier plays with ROI below 0. All books: Nov skip -3.6 (2.0) n2,000 vs keep -1.2 (2.4) n2,112 (all -2.3); Oct,
  players with 5+ earlier, skip +0.1 (3.3) n766 vs keep +0.6 (3.8) n748, not reversed; Dec 12-01 skip +0.3 n74 vs keep +16.7 n87. Four
  books: Nov skip -6.6 (2.1) vs keep -0.9 (2.2); Oct with history -0.1 vs +2.7. 10+ earlier: Nov all books -4.5 vs -0.7. Caution: the
  earlier ROI does not predict the next result as a number (correlation -0.006 Oct, -0.003 Nov, 5+ earlier), and Nov by earlier-ROI band
  is not ordered (-40% or worse +3.8, -40..-20 -2.0, -20..0 -6.7, 0..20 +2.8, 20..40 -3.1, 40%+ -7.3), so the split at 0 is not a
  graded "keeps losing" effect. By line and side the skip group is lower in 5 of 6 (3.5 Over the exception, n97). Reading: a lean to
  watch forward through December (counted from 2026-12-01); nothing changes in searches without the operator.

### P2.94 SOG: when to bet, morning vs 1 pm vs last price (rerun, research only, pre-registered 2026-12-02)

Operator 2026-12-02: "we've done this before and determined it really didn't matter, but let's do it again anyway." Earlier: P2.73
(12-01, "morning, 1 pm and last differ little for SOG model plays"); moneyline P2.7 (morning better). Rerun with the season through
12-01 and the P2.90 framing. Scratch `tmp/roi/timing.py`; data `tmp/roi/toward_p.pkl`.

- (a) Primary: plays chosen at 1 pm (EV 0+, best 1 pm price, 2+ other two-sided books), each priced at the best morning, 1 pm and
  last pregame price, on the plays that have all three; ROI with SE by slate, by month, line and side, all books and the four.
- (b) Each snapshot's own EV 0+ plays (model against that snapshot's price), ROI and play count.
- Reading fixed first: a timing is better if its ROI on (a) beats 1 pm's by 2+ SE pooled and is not reversed in either month;
  otherwise timing does not matter for SOG. The move toward / against our side (P2.86/P2.90) is not re-judged here.
- Result 2026-12-02: timing does not matter for SOG, as found before; the last pregame price is slightly the worst. (a) 3,968 plays
  with all three prices, 35 slates (the morning snapshot exists on 35 of 53), all books: morning -0.9, 1 pm -0.2, last -0.7 (SE 1.7);
  paired morning minus 1 pm -0.7 (0.1), last minus 1 pm -0.5 (0.1), same sign in Oct and Nov; four books -0.9 and -0.4. This favours
  1 pm by construction (plays chosen on the 1 pm price), so it is not read as a 1 pm advantage. (b) each snapshot's own EV 0+ plays on
  the same 35 slates, all books: morning +1.0 (1.5) n3,919, 1 pm +0.2 (1.4) n5,067, last -1.2 (1.4) n5,393; Oct +8.2 / +6.3 / +6.0, Nov
  -1.5 / -2.3 / -4.2. Four books -1.7 / -1.1 / -2.7. No timing beats 1 pm by 2 SE; last is lowest in both months. Scratch
  `tmp/roi/timing.py`.

### P2.93 SOG: referee crew (research only, pre-registered 2026-12-02)

Operator 2026-12-02: "Test referee crews next." Penalty calls drive power-play time, which drives shots. Not tested before (no
backlog entry; no referee data stored). Results only, no price input. Script `backend/nhl/scripts/research_nhl_sog_referees.py`.

- Data: the two referees per game from the public NHL feed (`api-web.nhle.com/v1/gamecenter/{id}/right-rail`, `gameInfo.referees`),
  regular season 2023-24 onward, saved to `artifacts/analysis/nhl/sog_hgb_count_model/referees_2026-12-02/referee_assignments.csv`.
- Per game: PP minutes (sum over both teams of each team's largest skater PP TOI) and total SOG, from skater logs. Per referee, strictly
  before tonight: decayed (half-life 40 games) ratio of his games' PP minutes, and of total SOG, to the league mean of the same
  season, shrunk to 1 with 10 games. Crew inputs = mean of the two referees: `ref_pp` and `ref_sog`.
- Descriptive first: the crew factors' spread, and per-referee persistence (2024-25 against 2025-26 PP-minute ratios, referees with
  30+ games in both).
- Arms on V2's recipe and settings: V2; REF (+ ref_pp, ref_sog); MR_LINEUP (P2.82); MR_LINEUP_REF. Windows as P2.82.
- Success (stated before running): REF beats V2 on Poisson log loss by more than 2 SE in both 2025-26 windows and is not worse on
  2026; then log loss against the market and EV 0+ ROI at the best 1 pm price, October and November 2026, all books and the four.
  A consistent direction short of 2 SE is reported as a lean (operator guidance 2026-12-02). Live use would also need the crew
  before the 1 pm price (to be checked if the test passes).
- Result 2026-12-02: FAILED; referee crews do not move shot counts. 4,374 games fetched (4,373 with two referees); grading
  `tmp/roi/ref_grade.py`. Referees differ a little on PP time and it partly carries over (per-referee PP ratio, 30+ games both seasons:
  season-to-season correlation 0.36 and 0.20, sd 0.05-0.06), but the crew factor is narrow (ref_pp sd 0.033, p10-p90 0.96-1.04) and
  barely predicts the game's PP minutes (correlation 0.07); ref_sog sd 0.008, correlation with game SOG 0.003. Poisson log loss x1000
  (2025-10..12 / 2026-01..04 / 2026-10..11-30): REF minus V2 -0.18 (0.31) / -0.13 (0.37) / +0.16 (0.26); MR_LINEUP_REF minus MR_LINEUP
  -0.69 (0.36) / -0.12 (0.31) / -0.11 (0.30). Against the market 1.5: V2 +4.5, REF +5.1, MR_LINEUP +3.5, MR_LINEUP_REF +3.8. EV 0+ ROI
  all books Oct / Nov: V2 +1.2 / -0.1, REF 0.0 / +0.1, MR_LINEUP +2.1 / +1.3, MR_LINEUP_REF +2.6 / +1.2; four books REF -3.8 / -2.0,
  MR_LINEUP_REF +1.5 / -2.3. No lean: the one better window (2025-10..12) is not repeated and the market gap widens. Pregame crew
  availability was not checked (not needed).

### P2.92 SOG candidate shadows: retrospective record from 2026-10-25 (2026-12-02)

Operator 2026-12-02: "these sog tests and shadows should have started at the beginning of the season" ... "Yes, backfill". Done: a
`--retrospective` mode in the shadow runner and grader (contract "SOG candidate shadows"). Every arm not retired (SOG_PPU, SOG_TOT_PPU,
SOG_MEM_ROLE, SOG_MR_LINEUP, SOG_MR_LINEUP_OUT) scored on 102 daily runs, slates 10-25..12-01 (98 scored, 1 run without V2 features),
V2 rescored on each run's features as the baseline. Labelled retrospective: the arms were chosen after seeing these slates, and runs
before 11-15 carry pre-correction inputs where those applied. Lost for good: Daily Faceoff before 11-22 (pages keep no history) and the
watch's lineup-out list in October (teammate-out then sees only players missing from the candidate rows).

- Grades 2026-12-02, 36 slates, 9,377 player-games (`artifacts/analysis/nhl/sog_candidate_shadow_grades/retrospective_2026-10-25_2026-12-01/`).
  Log loss minus V2 x1000, all player-games, 1.5 / 2.5 / 3.5: PPU -0.08 / +0.12 / -0.16; TOT_PPU -0.74 / -0.82 / -0.80; MEM_ROLE -0.76 /
  -0.66 / -0.49; MR_LINEUP -1.04 / -0.86 / -0.59; MR_LINEUP_OUT -1.07 / -0.75 / -0.50. Two-sided lines against the market (log loss):
  1.5 market 0.6566, V2 0.6548, TOT_PPU 0.6523, MR_LINEUP 0.6530; 2.5 market 0.6194, V2 0.6248, MR_LINEUP 0.6223, TOT_PPU 0.6226.
- EV 0+ ROI, all books, 1.5 / 2.5 (V2 -2.7 / -2.5): PPU -2.2 / -1.3; TOT_PPU +0.7 / +1.7; MEM_ROLE +0.2 / +0.1; MR_LINEUP +2.4 / -1.0;
  MR_LINEUP_OUT +1.4 / -1.3. Four books (V2 -3.4 / -3.1): PPU -4.5 / -3.2; TOT_PPU -1.1 / +0.2; MEM_ROLE -2.1 / -2.4; MR_LINEUP
  +0.8 / -1.4; MR_LINEUP_OUT -0.1 / -1.9. SE about 1.5-3 points each.
- Reading: every arm but PPU beats V2 on these slates; MR_LINEUP leads at 1.5 and TOT_PPU at 2.5 and 3.5; teammate-out adds nothing over
  MR_LINEUP here (October's lineup-out list is missing). Reviewed with the live record on 2026-12-31; this record informs, it does not
  decide.

### P2.91 Grade Daily Faceoff even-strength line moves against SOG outcomes (research only, pre-registered 2026-12-02)

Operator 2026-12-02: "Test the even strength line moves next." Companion to P2.87 (PP moves only); same captures, reference rule
and outcomes. Scratch `tmp/roi/linemove.py`. Slates 11-23..12-01 (captures from 11-22; 12-02 not yet played).

- Line per player: forwards F1-F4, defence pairs D1-D3, from the slate's newest Daily Faceoff capture before 1 pm PT, against the newest
  capture of the team's previous slate (P2.85 rule); only teams whose page carries a report; only players dressing tonight per the
  report. Groups, forwards and defence apart: moved up (a higher line or pair), moved down, new (not on the reference lines: returning,
  recalled or a healthy scratch back), unchanged by line.
- Per group: player-games, actual even-strength-proxy ice time (total TOI minus PP TOI) against the player's previous game (did the
  move happen), actual SOG, V2's expected SOG (production, last run of the slate), actual / expected with SE by slate; Over 1.5 where
  priced: actual rate vs model vs market (1 pm median no-vig, two-sided).
- Reading fixed first: a line move is information worth acting on if the moved-up group's actual / expected is above the unchanged
  groups' and the moved-down group's is below, with SE; and the market did not already price it (market P(Over) no closer to the
  actual rate than the model's). A consistent direction short of 2 SE is reported as a lean (operator guidance 2026-12-02). The watch
  is unchanged without the operator.
- Result 2026-12-02: no support; a reported line move did not change shots against V2, and forwards moved up did not get more
  even-strength time. 7 slates, 61 reported team-games, 1,070 player-games; data `tmp/roi/linemove.pkl`. Actual / V2 expected SOG
  (difference per game, SE), with ES minutes (TOI minus PP TOI) against the previous game:
  forwards up n 66: 0.97 (-0.05, 0.12), ES -0.29; down n 62: 0.97 (-0.05, 0.14), ES -0.73; new n 44: 1.09 (+0.11, 0.15), ES +1.26;
  unchanged n 540: 0.97 (-0.04, 0.04). Defence up n 26: 0.76 (-0.28, 0.15); down n 17: 1.25 (+0.28, 0.29), the opposite of the
  expected direction; new n 18: 1.05; unchanged n 297: 1.03. Over 1.5 where priced, actual / model / market: forwards up (48) 44% / 50%
  / 52%, down (40) 48% / 53% / 53%, unchanged (311) 58% / 57% / 56%. Not pre-registered, seen: unchanged F4 1.15 and F1 0.92, D1 1.10.
  The skater logs' `ev_sog` is empty for 2026-27, so EV shots could not be split out. Reading: Daily Faceoff's even-strength line
  labels do not sort shots beyond V2 and the market prices these players like the model; the watch's line list stays information
  only.

### P2.90 SOG: market moved 3+ points toward our side before the bet (forward test, pre-registered 2026-12-02)

Operator 2026-12-02: "Pre-register and run the price move toward test." The lead came out of P2.86 (Oct-Nov 2026, not
pre-registered): EV 0+ SOG plays whose market moved 3+ points toward our side won in both months (all books +18.5 (9.5) n82,
+6.0 (7.6) n155). It was found in that data, so it is tested only on slates it has not seen: 2026-12-01 onward. The 2025-26 odds
history (`backend/nhl/exports/odds_history/`) holds one snapshot a day (23:00 UTC), so it cannot measure movement during the day.
Scratch `tmp/roi/toward.py`; definitions unchanged from P2.86.

- Movement = market P(our side) at the 1 pm PT capture minus the same line's first two-sided capture that day (median no-vig,
  books with hold 1.15 or less, 2+ books), in points. Plays: every SOG line and side at the best 1 pm price where 2+ other books
  quote both sides, published model, EV 0+; all books (primary) and the four.
- Groups: toward 3+ against everything else with movement (against, flat, toward 1-3). ROI with SE by slate, plays, by line and
  side; EV 10-point bands reported, not judged.
- Check first: the script must reproduce P2.86's Oct and Nov toward 3+ figures before forward slates are read.
- Success (stated before running): on forward slates, all books, toward 3+ EV 0+ ROI is positive and above the rest's; judged at
  80 toward 3+ plays (October's count) or at the 2026-12-31 review, whichever comes first. Readouts before then are reported, not
  judged. Per the operator's 2026-12-02 guidance a consistent direction short of 2 SE is reported as a lean. Nothing changes in
  searches without the operator.
- Status 2026-12-02: RUNNING (forward). Check passed: the rerun reproduces P2.86 exactly (all books Oct +18.5 (9.5) n82, Nov +6.0
  (7.6) n155; rest +0.9 n3,112 and -2.7 n3,957). First forward readout, 12-01 only (not judged): all books toward 3+ +6.2 n5, rest
  +9.3 n156; four books +30.2 n4, +15.1 n128. Toward 3+ plays per slate: Oct mean 3.4 (median 2, 0-21, 8 of 24 slates none), Nov 5.5
  (median 4, 0-17, 3 of 28 none); at November's rate 80 plays takes about 15 slates (mid-December). Rerun `./bin/python tmp/roi/toward.py <last graded slate>`.

### P2.89 SOG: top teammate out (research only, pre-registered 2026-12-02)

Operator 2026-12-02: "Test top teammate out." Reuses the Points definition (2026-11-22, `tmp/points_player_out/build_out.py`:
the previous lineup's players who did not play tonight; top 3 by rate), rated by shots instead of points. Results only, no price
input. Script `backend/nhl/scripts/research_nhl_sog_teammate_out.py`.

- Per team-game (regular season, 2023-24 onward, rosters from skater logs, TOI > 0): players in the team's previous game who do not
  play tonight. Each rated by SOG per game over his last 10 games before tonight. Inputs: `out_top3` (how many of the previous
  lineup's top-3 shooters are missing), `out_sog` (missing players' summed SOG per game), `out_share` (that over the previous
  lineup's total). Uses who actually sat (known pregame from lineup news; live capture would use the lineup-out list).
- Arms on V2's recipe and settings: V2; OUT (+ these); MR_LINEUP (P2.82); MR_LINEUP_OUT. Windows as P2.82.
- Descriptive: actual / V2 expected SOG for teammates of a missing top-3 shooter, by the player's own rank on the team.
- Success (stated before running): OUT beats V2 on Poisson log loss by more than 2 SE in both 2025-26 windows and is not worse on
  2026; then log loss against the market and EV 0+ ROI at the best 1 pm price, October and November 2026, all books and the four.
  A consistent direction short of 2 SE is reported as a lean (operator guidance 2026-12-02).
- Result 2026-12-02: FAILED the bar for OUT alone; LEAN for adding it to MR_LINEUP. Output
  `artifacts/analysis/nhl/sog_hgb_count_model/teammate_out_2026-12-02/predictions.pkl`, grading `tmp/roi/out_grade.py`. A top-3 shooter
  is missing for 5-7% of player-games. Poisson log loss x1000 (2025-10..12 / 2026-01..04 / 2026-10..11-30): OUT minus V2 +0.17 (0.35) /
  +0.02 (0.35) / -0.65 (0.29); MR_LINEUP_OUT minus MR_LINEUP -0.30 (0.37) / -0.37 (0.30) / -0.65 (0.25), better in all three windows.
  Against the market: 1.5 V2 +4.5, MR_LINEUP +3.5, MR_LINEUP_OUT +2.9 (closest of any SOG candidate); 2.5 +5.3 / +4.0 / +3.5. EV 0+ ROI
  all books Oct / Nov: V2 +1.2 / -0.1, MR_LINEUP +2.1 / +1.3, MR_LINEUP_OUT +2.0 / +2.4; four books V2 -2.3 / -1.8, MR_LINEUP +0.2 / -1.8,
  MR_LINEUP_OUT 0.0 / -0.4. Teammates of a missing top-3 shooter, actual / V2 by own rank: 1-3 1.021, 4-6 1.041, 7-12 1.022, 13+ 1.074
  (+0.07 a game, SE 0.03), against 1.01-1.02 with nobody out: the depth players pick up the missing shots. Live use needs tonight's
  absences (the watch's lineup-out list); training used who actually sat.
- SHADOW RUNNING (operator 2026-12-02, "Yes, shadow it"): arm `SOG_MR_LINEUP_OUT` in the SOG candidate shadows from slate 2026-12-02
  (contract "SOG candidate shadows"); live inputs `backend/nhl/sog_teammate_out.py`. Review with the other SOG shadows on 2026-12-31.

### P2.88 SOG: rink (home scorer) effect (research only, pre-registered 2026-12-02)

Operator 2026-12-02: "test rink effects". Shots on goal are counted by each arena's official scorer, and arenas differ (a known
effect in hockey data). Not tested before (no backlog entry). Results only, no price input. Script
`backend/nhl/scripts/research_nhl_sog_rink.py`.

- Rink factor for tonight's arena (the home team's), strictly before tonight, 2023-24 onward, regular season: total SOG (both teams)
  in the home team's home games over total SOG in its away games, each decayed by games (half-life 40) and shrunk to 1 with 10 games
  each side. The same teams play both sets of games, so the ratio isolates the arena's count.
- Descriptive first: the factor's spread, and season-to-season persistence (2024-25 end-of-season factors vs 2025-26 home/away ratios).
- Arms on V2's recipe and settings: V2; RINK (+ rink_factor); MR_LINEUP (P2.82); MR_LINEUP_RINK. Windows as P2.82.
- Success (stated before running): RINK beats V2 on Poisson log loss by more than 2 SE in both 2025-26 windows and is not worse on
  2026; then log loss against the market and EV 0+ ROI at the best 1 pm price, October and November 2026, all books and the four.
  Per the operator's 2026-12-02 guidance, a consistent direction short of 2 SE is reported as a lean.
- Result 2026-12-02: FAILED; no rink effect worth using. Output `artifacts/analysis/nhl/sog_hgb_count_model/rink_2026-12-02/predictions.pkl`,
  grading `tmp/roi/rink_grade.py`. Rink factor spread small (2025-26 games sd 0.024, p10-p90 0.973-1.032) and barely persistent: arena
  home/away total SOG ratio correlates 0.27 (2023-24 to 2024-25) and 0.16 (to 2025-26), about what noise alone gives at 41 games a side.
  Poisson log loss minus V2 x1000 (2025-10..12 / 2026-01..04 / 2026-10..11-30): RINK -0.12 (0.34) / -0.51 (0.30) / +0.02 (0.30);
  MR_LINEUP_RINK minus MR_LINEUP -0.72 (0.39) / +0.24 (0.31) / -0.44 (0.34). Against the market 1.5: V2 +4.5, RINK +4.9; 2.5 +5.3 / +5.1.
  EV 0+ ROI all books Oct / Nov: V2 +1.2 / -0.1, RINK +1.2 / -1.1; MR_LINEUP +2.1 / +1.3, MR_LINEUP_RINK +2.0 / +1.2. No lean either way.
  Side check (not pre-registered; operator: "soft ice" in warm-climate arenas): FLA, TBL, CAR, DAL, NSH, ANA, LAK, SJS, VGK, ARI/UTA vs
  the rest, 2023-24..2026-27: home/away SOG ratio 0.99-1.01 in both groups every season; share of attempts on goal within 0.5 point;
  by month no warm-arena drift in October, March or April. Soft ice does not change shot counts.

### P2.87 Grade Daily Faceoff power-play moves against SOG outcomes (research only, pre-registered 2026-12-02)

Operator 2026-12-02: "check pp1 player movement" (after the P2.85 watch section was read as "avoid" on an untested signal).
Scratch `tmp/roi/ppmove.py`. Slates 11-23..12-01 (Daily Faceoff captures from 11-22; the first slate has no previous slate).

- PP unit per player: the slate's newest Daily Faceoff capture before 1 pm PT, against the newest capture of the team's previous slate
  (P2.85 rule); only teams whose page carries a report. Groups: moved up to PP1, moved down from PP1, other moves (none/PP2), unchanged
  PP1, unchanged PP2, unchanged none.
- Per group: player-games, actual PP minutes then (did the move happen), actual SOG, V2's expected SOG (production, last run of
  the slate), actual / expected; P(Over 1.5) model vs market (1 pm median no-vig, two-sided) vs actual Over rate.
- Reading fixed first: a move is information worth acting on if the moved-up group's actual / expected is above the unchanged
  groups' and the moved-down group's is below, with SE; and whether the market already priced it (market P(Over) closer to the
  actual rate than the model's).
- Result 2026-12-02: no support for acting on PP1 moves; the moved-up group shot fewer than V2 expected. 7 slates (11-23..12-01 with
  reported teams and a previous slate), 1,070 player-games; data `tmp/roi/ppmove.pkl`. Actual / V2 expected SOG (difference per game, SE):
  up to PP1 n 28: 0.75 (-0.50, 0.27), PP minutes 2.38 (unchanged PP1 3.32); down from PP1 n 16: 0.95 (-0.09, 0.21); other moves n 61:
  1.07; unchanged PP1 n 274: 0.96; PP2 n 241: 1.03; none n 450: 1.02. Over 1.5 where priced, actual / model / market: up to PP1 (16)
  44% / 58% / 58%; down from PP1 (10) 80% / 56% / 53%. Reading: in this small sample a reported PP1 promotion did not raise shots above
  V2's number (the opposite, under 2 SE), and the market priced these players like the model. The watch's PP-move list stays
  information only; regrade when more slates exist.

### P2.86 SOG skip signal: market movement against our side before the bet (research only, pre-registered 2026-12-02)

Operator 2026-12-02: "Pre-register and run it" (first skip-layer signal; October's winning month came from skipping model results
after research, and the watch has found the market usually right). Question: do SOG plays whose market moved away from our side
during the day lose, and does skipping them lift ROI? Scratch `tmp/roi/move.py`; data: stored odds captures, regular season 10-01..11-30.

- Market P(side) = median no-vig of books quoting both sides (hold 1.15 or less, 2+ books), as the every-line review (P2.77).
  Movement = market P(our side) at the 1 pm PT capture minus the same line's first capture that day with such a market (points).
- Plays: every SOG line and side at the best 1 pm price where 2+ other books quote both sides, published model, EV 0+ (primary) and
  every 10-point EV band; all books and the four.
- Bands: against 3+ points, against 1-3, flat (within 1), toward 1-3, toward 3+. ROI, plays, SE by slate, October and November apart,
  by line and side.
- Success (stated before running): plays the market moved against by 1+ point lose more than the rest in both months (all books), and
  EV 0+ ROI without them is above EV 0+ ROI with them in both months. Nothing changes in searches without the operator.
- Result 2026-12-02: FAILED; the signal reversed between months. Lines `tmp/roi/move_lines.pkl` (11,000 SOG lines with a two-sided market
  at the first capture and at 1 pm), grading `tmp/roi/move_grade.py`; every EV 0+ play had both. EV 0+, all books, moved against 1+ vs
  the rest: October -2.6 (5.1) 282 vs +1.8 (2.1) 2,912; November +5.3 (3.5) 666 vs -3.8 (1.5) 3,446. Four books: October -6.3 vs -1.0,
  November +5.1 vs -5.6. By line and side the direction flips as often as it holds. Not tested before and not a pre-registered
  rule: moved toward our side 3+ points won in both months (all books +18.5 (9.5) 82, +6.0 (7.6) 155; four +11.6, +1.3), under 2 SE
  pooled; a lead to watch, not a rule. Reading: the market's moves during the day do not sort our SOG plays into losers to skip.

### P2.85 Input watch: Daily Faceoff lines vs last game (2026-12-02)

Operator 2026-12-02: "Add daily face-off lineup to the watch" (power-play moves in a Tampa Bay beat report changed three of the
day's station results, but the watch read only NHL.com, which had not posted). Done: `input_watch.dailyfaceoff_changes`, JSON
`news.dailyfaceoff`, subsection "Daily Faceoff lines vs last game" and a Highlights line for PP moves of priced players; reused
the existing Daily Faceoff capture (P2.64) and the late lineup watch. First render: 2026-12-02 late watch (15 PP moves across 5
teams). Watch-only; not graded. Open: the reference is the previous slate's newest capture, which is the pregame lines going into
the last game, not what was played (captures exist only for slate teams); grading PP moves against the next game's shift charts is
not built.

### P2.84 SOG: player against tonight's opponent, past seasons (research only, pre-registered 2026-12-02)

Operator 2026-12-02: "Yes, if not already done, test player versus opponent history." October's winning station month came from the
operator's own lookups, including each player's past results against that team. Not tested before (no backlog entry). Results only,
no price input. Script `backend/nhl/scripts/research_nhl_sog_vs_opponent.py`.

- From every earlier game the player played against tonight's opponent, 2023-24 onward, regular season and playoffs (strict prior by date):
  games (`h2h_games`), SOG per 60 against them (`h2h_sog60`), and the ratio of his shots against them to what his own overall rate
  to that date would give in those minutes, shrunk with 5 shots each side (`h2h_ratio`).
- Arms on V2's recipe and settings: V2; H2H (+ these); MR_LINEUP (P2.82); MR_LINEUP_H2H. Windows as P2.82 (2025-10..12, 2026-01..04,
  2026-10..11-30).
- Success (stated before running): H2H beats V2 on Poisson log loss by more than 2 SE in both 2025-26 windows and is not worse on 2026;
  MR_LINEUP_H2H read the same way against MR_LINEUP. Then log loss against the market and ROI at the best 1 pm price (EV 0+) in October and
  November 2026, all books and the four, beside V2 and MR_LINEUP.
- Result 2026-12-02: FAILED; no measurable gain. Output `artifacts/analysis/nhl/sog_hgb_count_model/vs_opponent_2026-12-02/predictions.pkl`,
  grading `tmp/roi/h2h_grade.py`. 91-94% of player-games have at least one earlier game against the opponent (median 4-6).
  Poisson log loss minus V2 x1000 (2025-10..12 / 2026-01..04 / 2026-10..11-30): H2H -0.69 (0.37) / +0.13 (0.36) / -0.20 (0.35);
  MR_LINEUP_H2H minus MR_LINEUP -0.11 (0.37) / -0.14 (0.38) / -0.51 (0.42). Against the market: 1.5 V2 +4.5, H2H +4.3, MR_LINEUP +3.5,
  MR_LINEUP_H2H +3.0; 2.5 +5.3 / +4.8 / +4.0 / +4.0. EV 0+ ROI all books Oct / Nov: V2 +1.2 / -0.1, H2H +0.3 / -0.0, MR_LINEUP +2.1 / +1.3,
  MR_LINEUP_H2H +1.8 / +0.9; four books V2 -2.3 / -1.8, H2H -1.7 / -1.5, MR_LINEUP +0.2 / -1.8, MR_LINEUP_H2H +0.8 / -1.6.
  Reading: a player's past shots against a team say little beyond his own rate and the opponent's recent shots allowed (already in V2);
  with 4-6 games per pair the history is mostly noise. Not shadowed.

### P2.83 SOG: weekly refit (research only, pre-registered 2026-12-02)

Operator 2026-12-02: "why not update/retrain the model every week?" V2 is trained to 2026-04-15 and has seen no 2026-27 game;
the market's lead over V2 grows through a season (P2.82 November check). Results only, no price input. Script
`backend/nhl/scripts/research_nhl_sog_weekly_refit.py`.

- Each test week (Monday to Sunday) is predicted by V2's recipe and settings refit on every 2024-25-onward game before that Monday,
  so this season's games enter training as it goes. Arms: WEEKLY_V2 (V2's 20 inputs), WEEKLY_MR_LINEUP (+ P2.74 memory and role +
  P2.82 lineup). Comparators: the same recipes fit once per window (P2.82 predictions: 2025-10..12 fit 2024-25, 2026-01..04 fit
  before 2026, 2026-10.. fit 2024-25 and 2025-26).
- Test weeks: 2025-26 regular season and 2026-27 to 11-30.
- Success (stated before running): WEEKLY_V2 beats static V2 on Poisson log loss by more than 2 SE (by slate) over 2025-26 and is not
  worse on 2026-27; then log loss against the market by month, and ROI at the best 1 pm price from its own EV (EV 0+ and 10-point
  bands) in October and November 2026, all books and the four, static beside it. WEEKLY_MR_LINEUP is read the same way against
  static MR_LINEUP.
- Result 2026-12-02: WEEKLY_V2 met the log-loss bar, with no ROI gain; WEEKLY_MR_LINEUP is the best SOG candidate so far. Output
  `artifacts/analysis/nhl/sog_hgb_count_model/weekly_refit_2026-12-02/predictions.pkl` (62,191 player-games, 34 weekly fits per arm),
  grading `tmp/roi/weekly_grade.py`. Poisson log loss weekly minus static x1000 (SE by slate), 2025-26 / 2026-27 to 11-30: WEEKLY_V2
  -1.00 (0.35) / +0.13 (0.37); WEEKLY_MR_LINEUP vs MR_LINEUP -0.83 (0.35) / -0.95 (0.48); WEEKLY_MR_LINEUP vs V2 -2.65 (0.50) / -1.74
  (0.66), November 2026 -2.29 (0.78). Against the market, 1.5 Oct / Nov: V2 +5.4 / +3.8, WEEKLY_V2 +6.3 / +4.6, WEEKLY_MR_LINEUP
  +3.0 / +2.3; 2.5: V2 +2.0 / +7.5, WEEKLY_MR_LINEUP -0.7 / +5.5. EV 0+ ROI all books Oct / Nov: V2 +1.2 / -0.1, WEEKLY_V2 -0.8 / -0.7,
  MR_LINEUP +2.1 / +1.3, WEEKLY_MR_LINEUP +2.0 / +2.3; four books V2 -2.3 / -1.8, WEEKLY_V2 -4.4 / -2.7, MR_LINEUP +0.2 / -1.8,
  WEEKLY_MR_LINEUP -0.4 / +0.8. Reading: V2's inputs are already rolling rates, so refitting V2 alone adds little and did not help ROI;
  refitting the richer arm helped this season (about 2 SE), most in November. Nothing live changes; a weekly-refit shadow of
  MR_LINEUP needs operator approval.
- Decision 2026-12-02: NO WEEKLY REFIT. Operator: "no reason to retrain weekly if nothing positive results from it." No weekly-refit
  shadow; V2 and the SOG_MR_LINEUP shadow stay as frozen.

### P2.82 SOG: lineup inputs, linemates, role and matchup from shift charts (research only, pre-registered 2026-12-01)

Operator 2026-12-01: "the game is about matchups and which set of players are driving tonight and which are today's passengers ...
run the lineup test." Results only, no price input. Script `backend/nhl/scripts/research_nhl_sog_lineup_inputs.py`. Shift charts and
play-by-play as P2.81; 2026-27 scored to 11-15 (play-by-play end).

- From his previous game's shifts (known before tonight): his two most-shared teammates (linemates), their SOG per 60 as of tonight
  (`sog60_10`), how many of them dress tonight (tonight's lineup, known at warmups), linemate stability (overlap with the game before),
  his ice-time rank among his team's forwards or defence.
- Driver or passenger: his share of his on-ice team attempts (individual attempts / on-ice attempts for), decayed half-life 10.
- Matchup: tonight's opponent defence, ranked by recent minutes: on-ice attempts against per 60 of the top pair and of the rest.
- Arms on V2's recipe and settings: V2; LINEUP (+ these inputs); MR_LINEUP (+ P2.74 memory and role + these). Windows as P2.74.
- Success (stated before running): LINEUP beats V2 on Poisson log loss by more than 2 SE in both 2025-26 windows and is not worse on
  2026; then ROI at the best 1 pm price from its own EV, by line, side and month (to 11-15), V2 beside it.
- Result 2026-12-01: accuracy bar met on 2025-26, flat on 2026, no ROI gain. Output
  `artifacts/analysis/nhl/sog_hgb_count_model/lineup_inputs_2026-12-01/predictions.pkl`, grading `tmp/roi/lineup_grade.py`. Coverage 94-100%.
  Poisson log loss minus V2 x1000 (2025-10..12 / 2026-01..04 / 2026-10..11-15): LINEUP -1.72 (0.44) / -1.68 (0.54) / +0.04 (0.77);
  MR_LINEUP -1.86 (0.63) / -1.78 (0.69) / -0.73 (0.90). Against the market (two-sided, to 11-15): 1.5 V2 +5.9, LINEUP +6.3, MR_LINEUP +4.5;
  2.5 +4.4 / +4.5 / +2.9 (MR_LINEUP closest to the market of any SOG candidate so far). EV 0+ ROI all books Oct V2 +1.2, LINEUP +1.1,
  MR_LINEUP +2.1; Nov 1-15 +0.7 / -1.4 / -0.3; four books Oct -2.3 / -1.4 / +0.2, Nov 1-15 -1.6 / -2.0 / -2.8.
  Reading: the first lineup/matchup inputs with a clear gain on last season (about 3-4 SE in each window, larger than P2.81). This season,
  7 weeks, the gain is not there for LINEUP alone. The 2026 test can be doubled to 11-30 by fetching about 200 games of play-by-play
  (shift charts already stored to 11-30); a live shadow would need daily play-by-play and shift charts. Neither started.
- Extended to 11-30, 2026-12-01 (operator "Yes, fetch them"): 105 games of 2026-27 play-by-play fetched from the public NHL feed
  (`points_onice_xg_2026-11-16/pbp_2026`, manifest `pbp_2026_fill_to_1130_manifest.json`, 0 failures); `LAST_2026_PBP` set to 11-30.
  2026-10..11-30 (15,610 rows): LINEUP -0.41 (0.67), MR_LINEUP -0.79 (0.83). By month LINEUP: 2025-10..2026-03 -1.4 to -3.7 every month,
  2026-04 +1.13, 2026-10 +0.43, 2026-11 -1.47 (as last season). Lines carried from a player's previous game are stale at the start of a
  season and late in it, which fits October's and April's weaker results. Against the market: 1.5 V2 +4.5, LINEUP +4.7, MR_LINEUP +3.5;
  2.5 +5.3 / +5.2 / +4.0. EV 0+ ROI all books Oct V2 +1.2, LINEUP +1.1, MR_LINEUP +2.1; Nov -0.1 / +0.3 / +1.3; four books Oct -2.3 / -1.4
  / +0.2, Nov -1.8 / -0.7 / -1.8. LINEUP met the pre-registered accuracy bar (both 2025-26 windows past 2 SE; 2026 not worse).
  MR_LINEUP is the best SOG candidate so far against the market and on all-books ROI in both months. No shadow yet: live use needs
  play-by-play each day (shift charts are already stored daily in `nhl.shiftcharts_shifts`).
- November 2026 check (operator: "maybe the problem is November 2026"). V2 actual / predicted Nov 1.003 (Oct 1.013; 2025-26 months
  0.99-1.06). League skater SOG per 60 in October falls each season: 6.27, 5.94, 5.71, 5.52; November 2026 5.52 is in line. V2's log loss
  behind the market by month, 2025-26: Oct 3.4, Nov 4.0, Dec 2.8, Jan 4.6, Feb 6.0, Mar 9.5; 2026-27: Oct 3.5, Nov 5.4. November is not an
  anomaly in shots; the market's lead over V2 grows as a season goes on, last season too.
- SHADOW RUNNING from 2026-12-02 (operator "Yes, shadow it"): arm `SOG_MR_LINEUP` in the SOG candidate shadows (contract identity
  `54c3ae89…`); see the Comprehensive Daily Capture Contract for live parity. Review with the other SOG shadows on 2026-12-31: log loss
  against V2 on the same player-games and `roi.csv` by EV band. Nothing live changes without operator approval.

### P2.81 SOG: inputs beyond shot totals from play-by-play (research only, pre-registered 2026-12-01)

Operator 2026-12-01: "let's move to more than raw shots total and see what makes a difference." Results only, no price input.
Data: stored official play-by-play (2023-24 to 2025-26, 2026-27 to game 330, about 11-15) and shift charts (files and
`nhl.shiftcharts_shifts`, research login). Script `backend/nhl/scripts/research_nhl_sog_pbp_inputs.py`.

- Per player-game: even-strength and PP shots on goal, missed and blocked attempts, individual xG of unblocked attempts (the P2.46
  model: logistic on 2023-24 distance, angle, type, strength, rebound), attempts within 25 ft; on the ice: his team's and the
  opponent's attempts (CF, CA) and offensive / defensive zone faceoffs.
- Inputs (strict prior, games with data, decayed by games, half-life 10): per 60 of TOI each count; on-target rate
  SOG / attempts and offensive-zone faceoff share, both shrunk to the league.
- Arms on V2's recipe and settings: V2; DETAIL (+ individual inputs); ONICE (+ on-ice inputs); BOTH. Windows as P2.74:
  2025-10..12 (fit 2024-25), 2026-01..04 (fit before 2026), 2026-10-01..11-15 (fit both seasons).
- Success (stated before running): an arm beats V2 on Poisson log loss by more than 2 SE in both 2025-26 windows and is not worse
  on 2026; then ROI at the best 1 pm price from its own EV, 10-point bands, by line, side and month (to 11-15), V2 beside it.
- Result 2026-12-01: FAILED the bar; small consistent gain. 159,839 player-games (4,209 games); input coverage 99.5%+. Output
  `artifacts/analysis/nhl/sog_hgb_count_model/pbp_inputs_2026-12-01/predictions.pkl`, grading scratch `tmp/roi/pbp_grade.py`.
  Poisson log loss minus V2 x1000 (2025-10..12 / 2026-01..04 / 2026-10..11-15): DETAIL -0.62 (0.45) / -0.85 (0.47) / -0.81 (0.61);
  ONICE -0.33 (0.44) / -0.13 (0.41) / -0.88 (0.38); BOTH -0.89 (0.51) / -0.71 (0.43) / -0.84 (0.53). Better than V2 in all nine cells,
  none past 2 SE in both 2025-26 windows. Against the market (two-sided, to 11-15): 1.5 V2 +5.9, DETAIL +5.6, ONICE +6.5, BOTH +6.1;
  2.5 +4.4 / +5.6 / +3.7 / +5.0. EV 0+ ROI all books Oct V2 +1.2, BOTH +2.0; Nov 1-15 +0.7 vs -1.0: no ROI gain.
  Reading: what is in the play-by-play about a player's own shooting and his on-ice play is mostly already in his shot totals and
  minutes. The gain is about a third of memory and role (P2.74, -2.19 on 2025-10..12). Not shadowed.

### P2.80 SOG: per-player correction of V2 from each player's own results (research only, pre-registered 2026-12-01)

Operator 2026-12-01: "write and run the per player correction and find what becomes of it" (P2.74 found half the market's gap over V2
unexplained and persistent by player). Results only, no market price in the model. Nothing live changes without operator approval.

- Correction: lambda' = V2 * (A + k) / (E + k), where A = the player's decayed sum of actual shots and E = the decayed sum of V2's
  out-of-sample predictions over his earlier games (decay by games, half-life h), k = shrinkage in shots. Only games before the target game.
  The stream runs through 2025-26 into 2026-27 (P2.74 rebuild: V2 out of sample in every window).
- Tuning on 2025-26 only (both windows): h in {10, 20, 40, 80, none}, k in {5, 10, 20, 40, 80}; lowest Poisson deviance.
- Test, unchanged, on 2026-10-01..11-30: Poisson log loss x1000 against V2 (slate-clustered SE); log loss against the market on two-sided
  1.5 / 2.5 lines; ROI at the best 1 pm price from the corrected model's own EV in 10-point bands -40..+60 by line, side and month, all
  books and the four, V2 beside it; the short-stint group (1-50 NHL games in 2025-26) actual / predicted.
- Success (stated before running): better than V2 on 2026 log loss by more than 2 SE, and EV 0+ ROI above V2's in both months, all books.
- Result 2026-12-01: FAILED. Scratch `tmp/roi/ppc.py`, `tmp/roi/ppc.pkl`. Every setting was worse than V2 on 2025-26 (best h 10, k 80:
  +0.8 deviance x1000; weaker shrinkage much worse). 2026: Poisson log loss +2.42 (0.29) worse than V2 (Oct +2.65, Nov +2.18). Against the
  market: 1.5 +6.0 vs V2 +4.5, 2.5 +8.8 vs +5.3. EV 0+ ROI all books Oct -1.7 vs V2 +1.2, Nov -0.5 vs -0.1; four books worse in both.
  Short-stint group unchanged (actual / predicted 0.861 vs 0.862). Reading: a player's own past misses against V2 do not carry into his
  next games; V2 already holds what his results say. The market's persistent per-player edge comes from something other than his results.

### P2.79 SOG: shrink V2 toward the market before EV (research only, pre-registered 2026-12-01)

Operator 2026-12-01 "Yes, test it" (after P2.78: the station-play gap comes from picking V2's biggest disagreements with the price).
Research only; nothing live changes without operator approval.

- Probability: p = w * V2 + (1 - w) * market, per side, market = median no-vig of the other two-sided books (2+, hold 1.15 or less).
  Weights 0, 0.25, 0.5, 0.75, 1 (1 = V2 alone). EV = p * best price - 1.
- Weight chosen on 2025-26 only: V2 out-of-sample (P2.74 rebuild) with last season's 7 pm odds, lowest log loss per line (1.5, 2.5, 3.5);
  that season's EV 0+ ROI is shown beside it. Applied unchanged to 2026-10-01..11-30 at the best 1 pm price, all books and the four.
- Report: EV 0+ and 10-point EV bands (-40 to +60) by line, side and month for the chosen weight beside V2 alone. SE by slate.
- Success (stated before running): EV 0+ ROI with the chosen weight above V2 alone in both October and November, all books.
- Result 2026-12-01: PASSED on all books. Scratch `tmp/roi/shrink.py`, bands `tmp/roi/shrink_bands.txt`. 2025-26 chose w 0.25 on every line
  (log loss). EV 0+ ROI, V2 alone vs shrunk: all books Oct +1.2 (1.8) vs +2.8 (1.9), Nov -0.1 (1.4) vs +2.5 (1.5); four books Oct -2.3 vs -1.3,
  Nov -1.8 vs +0.7. Shrunk EV 0+ by line, all books Oct / Nov: Under 1.5 +7.1 / +0.4 (843 / 823), Under 2.5 +14.8 / +3.0 (405 / 473),
  Over 1.5 -1.8 / +0.1, Over 2.5 -1.0 / -2.5; 3.5 small. At the four books the Unders fade (Under 1.5 -0.6 / -10.6, Under 2.5 +6.4 / -4.3).
  Shrinking packs most plays into EV -10..+10; above +10 the counts are small. Not applied: the station fair is still V2 alone.
- Decision 2026-12-01: NOT ADOPTED. Operator: "using the model for 25% and the market for 75% then derive fair value. that's not that different
  than using 100% market." No shadow and no upload change. For the record, market alone (w 0) at EV 0+, all books: Oct -0.4, Nov +2.3; so the
  shrunk gain over market alone was about +3 in October and +0.2 in November. The station's mixing weights are not an option (the station
  prices only from our upload).

### P2.78 Calibration test, SOG V2 and Points (research only, pre-registered 2026-12-01)

Operator 2026-12-01: "we should test calibration"; "it's okay to be against the model"; Points stay in. Research only: no model, search,
site or published price uses a calibration layer without a separate operator approval (promotion route C).

- Method: Platt scaling per line, P(Over) = logistic(a + b * logit(model P(Over))), two numbers per line; Under = 1 - Over.
- SOG: fitted on V2's out-of-sample 2025-26 predictions (P2.74 rebuild, both windows) and outcomes; applied unchanged to V2 on
  2026-10-01..11-30 (same recipe, trained to 2026-04-15). Lines 1.5, 2.5, 3.5.
- Points: fitted on the published model's October 2026 probabilities and outcomes; applied unchanged to November. Lines 0.5, 1.5, 2.5.
- Grading: log loss against the market (two-sided lines, median no-vig of other books) raw vs calibrated; ROI at the best 1 pm price, all
  books and the four, in 10-point EV bands from -40 to +60 by line, side and month, raw beside calibrated. SE clustered by slate.
- Success (stated before running): calibrated log loss lower than raw on the test months, and calibrated EV 0+ ROI higher than raw EV 0+
  ROI on the same test months. Either result is reported; nothing is applied from it without approval.
- Result 2026-12-01 (operator: "I meant test calibration for sog"; scratch `tmp/roi/calib.py`, `tmp/roi/calib.pkl`). SOG fit on 2025-26:
  intercept about 0, slope 0.97 / 0.96 / 0.93 at 1.5 / 2.5 / 3.5, so V2 is already close to calibrated. Log loss minus market x1000, raw vs
  calibrated: 1.5 Oct +5.4 / +4.8, Nov +3.8 / +3.5; 2.5 +2.0 / +2.0, +7.5 / +7.5; 3.5 +4.8 / +5.8, +2.4 / -0.2. EV moves 1.4 points on average.
  ROI EV 0+, all books: Oct +1.2 raw / +0.5 calibrated, Nov -0.1 / +0.2; four books -2.3 / -2.7, -1.8 / -2.0. Fails the ROI test; nothing changes.
  Reading: the gap between the station fair and what the operator's plays won is not a level error in V2. It comes from choosing the plays where
  V2 disagrees most with the price, where V2 is wrong more often. Shrinking V2 toward the market (P2.73: SOG best at weight 0.25, +2.3 (1.7))
  addresses that and is the next candidate. Points was also fitted (October to November) but not reported: the operator meant SOG only.

### P2.77 Station record skip review: which entered plays lose (2026-12-01)

Operator 2026-12-01: "I'm waiting for the analysis of data to identify the losers. filters in use are not working." The station saves
entered plays only, so this grades the operator's own settled pregame NHL plays 2026-09-21..11-30 (base history to 11-16 plus the
saved dailies). Figures are the operator's record and stay in the git-ignored `artifacts/analysis/nhl/8rain_bets/skip_review_2026-12-01.md`;
scratch `tmp/roi/station{,2,3}.py`.

- Finding: the season's loss is Points and moneyline, in both months; SOG made money. SOG Under 1.5 is the best line, not one to avoid
  (the -13% SOG 1.5 Under figure quoted earlier was the Novig paper-maker ledger, not station plays). SOG Over 1.5 made money at
  Novig and lost elsewhere. BetOnline, Pinnacle and BookMaker lost; Novig made a little.
- The station fair (our uploaded model) put the win chance about 8 points above what the bets won; the price taken was close.
  That is why edge filters don't sort winners: edge size, EV band and timing show no steady pattern.
- Open: the operator chooses skips. Many cuts were read, so any skip is tracked on new slates from its start date.
- Bands within each line and side (operator: "I want to place bets in the bands that provide the favorable majority"). Every line,
  every slate, 10-01..11-30, 1 pm best price where 2+ other books quote both sides, published model, all books and the four; bands by
  model EV, American odds and model minus market. Scratch `tmp/roi/bands.py`, full table `tmp/roi/bands_all.csv` (352 cells with 150+ plays).
  - 31 cells were positive in both October and November; few clear 2 SE (SOG 1.5 Under, model 6+ points above market +9.6 (2.7), 895;
    Points 0.5 Over at -175..-249 +5.0 (3.1), 531, four books +4.2 (2.9)).
  - Out-of-sample test: bands chosen as winners in October, played in November. All books: EV-chosen -2.2 (1.2) vs the rest -3.2;
    odds -1.8 vs -3.1; model gap -3.3 vs -2.8. Four books -3.6 / -4.1 / -4.2 vs -5.6 to -5.9. Choosing at 5%+ was no better.
    The operator's own station plays the same way: EV bands -3.0 vs +3.3, odds bands -3.8 vs -4.0.
  - Reading: a band's past ROI barely carries into the next month (1-2 points at most, still losing). Band tables describe the past;
    they do not by themselves pick next month's winners. Any band rule is tracked on new slates only.
  - 10-point EV bands from -40 to +60 by line, side and month (operator: "somewhere in this heap exists profit"). Scratch `tmp/roi/ev10b.py`,
    table `tmp/roi/ev10_bands.csv`. Of 117 cells with 30+ plays in each month, 9 (all books) were positive in both: Points 0.5 Over EV 0..10
    (+1.0 / +3.2, 448 / 893), SOG 2.5 Under EV 0..10 (+13.6 / +1.3, 222 / 509), SOG 1.5 Under EV +20..+30 (+4.3 / +16.8, 136 / 53),
    SOG 3.5 Under EV 0..10, Points 1.5 Over EV +10..+20 (SE about 20-26), SOG 2.5 Over EV -30..-20, and smaller ones. None clears 2 SE in both months.
  - Rule set from findings that repeated (operator: "find out what can be applied from what we've learned from all we've tried that improves
    our roi"). Applied in order to the operator's station plays; scratch output `tmp/roi/ruleset.txt`; figures in the ignored skip review file.
    Kept: R1 no Points (lost in both months here and at every book in the every-line review), R2 no moneyline (both months, station only),
    R3 SOG Over 1.5 only at Novig (other books lost in both months). Dropped: no SOG Under 1.5 at model EV 0-10 (the plays it removed won in
    October) and the short-stint 2.5 Over skip (2 station plays; stays as the P2.76 paper rule). With R1-R3 the record turns positive in both
    months at about 10 plays a slate instead of 23. The rules were found in this same data, so the operator's next slates are the test;
    the operator applies them in the station searches.
  - Search list as proposed 2026-12-01 (operator: "what are the rules you are suggesting?"; Points already dropped by the operator).
    Superseded 2026-12-02 (operator): "Points will remain on the search list until it gets improved." Points stays on the list; R1
    is not in force. Points research is to improve the model, not market-side skip rules ("our testing has turned and is focused on
    the market side and not how to improve the model").
    EV = the station's EV column at the price taken. Play: SOG Over 1.5 at Novig, EV 0 to +20; SOG Under 1.5, EV +20 and up; SOG Under
    2.5, EV 0 to +10; SOG Under 3.5, EV 0 to +10 (small). Test only: SOG Under 1.5 at EV -20 to -10 (won both months in the every-line
    data; needs a search the model calls negative). Don't play: Points, moneyline, SOG Over 1.5 away from Novig, SOG Under 1.5 at EV
    0 to +20, SOG Over 2.5. Evidence: station plays and the every-line 10-point bands (`tmp/roi/ev10_bands.csv`), both months each.
  - Revised 2026-12-02 (operator: remove the both-months screen, which was the analyst's, not an operator rule): SOG bands with ROI above 0
    over October and November together and 60+ plays, every line, 1 pm best price. All books: Over 1.5 EV -20..0 and +30..+40; Under 1.5
    EV -20..-10 and +20..+50; Over 2.5 EV -30..-20; Under 2.5 EV 0..+10 and +20..+30; Over 3.5 EV 0..+10; Under 3.5 EV -10..+10. Four books
    adds Under 1.5 +10..+20, Over 2.5 +10..+20, Over 3.5 -30..-20, Under 3.5 -20..-10. SOG Over 1.5 at Novig EV 0..+20 stays (station plays).

### P2.76 Short-NHL-stint SOG 2.5 paper rules (pre-registered 2026-12-01, first slate 2026-12-02)

Operator 2026-12-01 "Yes, track it" (lead from the P2.74 short-stint recheck). Paper only: nothing is posted, staked or
changed on the site or in station searches.

- Group: skaters with 1-50 regular-season NHL games in 2025-26, counted from the frozen MEM_ROLE history
  (`arm=SOG_MEM_ROLE/skater_history_2023_2025.csv.gz`; matches the recheck's counts for all 929 players). 0 and 51+ are reported beside them.
- Price and plays: SOG 2.5 at the best 1 pm PT price where 2+ other books quote both sides (hold 1.15 or less), the grader's
  `priced_sides`; one unit; before fees. Universe: player-games the SOG shadow grader scores (V2 run before first puck drop, participants).
  Primary: all books. Secondary: BetOnline / Novig / Kalshi / Pinnacle.
- Rule A (back): every 2.5 Under for the group. Rule B (skip): drop every 2.5 Over for the group; its blind ROI is what the skip avoids.
- No EV filter, no model, no threshold or group change during the trial. Only slates from 2026-12-02 count (`period=counted`);
  10-01..12-01 were used to find the rule and are `seen`.
- Report: `stint.csv` from `grade_nhl_sog_candidate_shadows.py --start 2026-12-02 --end <day>` (n, players, slates, win rate,
  average implied price, ROI, SE by slate and by player). Check-in 12-31 (about 120 Under plays at the seen rate of about 4 a slate:
  too few to decide). Decision when 250 counted Under plays exist: keep rule A if its ROI is above 0 and rule B if the group's
  Over ROI is below 0 and below the 51+ Over; otherwise drop. Report the player count and ROI without the three best players
  beside it. No early stop for good results.
- Plumbing check on seen slates 11-16..11-30 (not counted): 1-50 Over 67 plays -26.0%, Under 47 plays +5.4%; 51+ Over -9.3%, Under +0.7%.

### P2.75 SOG bundle: memory and role + game lines + PP unit (pre-registered 2026-12-01)

- Status: **RUN 2026-12-01: FAILED rule 1; no arm proposed.** Research only. Operator 2026-12-01: "Yes, test bundle" (P2.60 left bundling for when another SOG contributor turned up).
- Reused: P2.74's inputs and windows, `points_candidate_shadows` PP unit and game lines (2023-24..2025-26 from the files the shadows were frozen on; 2026 from
  the capture code), `sog_hgb_features.BASE_KW` unchanged. Game lines are morning prices, so this arm does use a market input (team goals, total, win chance),
  not the SOG price.
- Arms against `MR` (P2.74 BOTH, the running shadow): MR+PPU, MR+TOT, MR+TOT+PPU (primary). Upper bound only, 2025-26: primary + the actual starting card.
- Windows as P2.74: 2025-10..12 (fit 2024-25), 2026-01..04, 2026-10-01..24, 2026-10-25..11-30. All have been scored for MR, none for the bundle; 2026
  game lines exist mostly from 11-01, missing before.
- Reading fixed first: a fifth shadow arm is proposed only if MR+TOT+PPU (1) beats MR by 2+ SE on 2025-10..12, all players; (2) has a negative point estimate
  against MR in 2026-01..04 and in all of 2026 (all players, and priced by 2+ books); (3) is not behind MR on two-sided 1.5 and 2.5 over 2026; (4) its ROI at
  EV -10%+ and at 0%+, all books, is not below MR's by more than 1 SE (paired). The bundle is compared with MR, not with V2 (beating V2 is not new).
- Results (`backend/nhl/scripts/research_nhl_sog_bundle.py`; scoring scratch `tmp/roi/{ev75,roi75}.py`). 2026 game totals held for 47% of rows (mostly from
  11-01), win chance 76%. Poisson x1000, MR+TOT+PPU against MR, all / priced: 2025-10..12 -0.21 (0.46) / -0.28 (0.84); 2026-01..04 -0.56 (0.48) / -0.84
  (1.05); 2026 all -0.54 (0.41) / -1.35 (0.73). Parts in 2026, all rows: TOT -0.97 (0.42), PPU -0.33 (0.41). Against V2 the bundle is -2.40 (0.65), -2.11
  (0.67), -1.40 (0.69).
- Rules: (1) FAIL, -0.21 (0.46) where 2+ SE was needed; (2) pass; (3) pass over 2026 (1.5 -1.10 (0.84), 2.5 -0.85 (0.80) against MR), though 2.5 is behind MR
  in 2025-10..12 (+1.4) and 2026-01..04 (+0.2); (4) pass, paired EV -10%+ +0.4 (0.3) and 0%+ +0.2 (0.9), last season +0.2 and -0.2.
- Upper bound, actual starting card on top: -2.69 (0.57) and -2.36 (0.71) against MR in 2025-26: still the largest input, and the one projections have not
  delivered live (P2.60 card arm worse than V2).
- Lead, not a rule (line 1.5 split out after the run): at 1.5 the bundle is nearer the market than MR in all four windows (-0.4, -1.1, -1.8, -0.7) and EV 0+
  ROI is higher in all four sets (+0.9 (1.1), +1.0 (1.2), +1.0 (0.8), +1.2 (1.0)); at 2.5 it is mixed or worse (-0.9, -0.4, -1.8, -0.8).

### P2.74 SOG candidate: longer memory and recent role, results only (pre-registered 2026-12-01)

- Status: **SHADOW RUNNING 2026-12-01 as `SOG_MEM_ROLE` (operator "Yes, shadow it"); review 2026-12-31.** Production unchanged. Operator 2026-12-01: SOG is the one focus; "Yes, build it". No price input, no calibration; nothing live or
  shadowed without the operator's approval.
- Searched first: decayed rates are not used anywhere in `backend/nhl` (only 5/10/20-game, season and prior-season windows in `sog_hgb_features`); recent-role
  inputs were tested alone in P2.60 (holdout -1.45 x1000, live +0.21) and in P2.73. Reused: `sog_hgb_features.build`, `BASE_KW` (V2's exact recipe, not tuned).
- Candidate = V2's 20 inputs + MEMORY (player SOG per 60 and minutes, exponentially decayed with half-lives 10, 30 and 80 games, across seasons) + ROLE
  (last-game and last-3 minutes and PP minutes, 30-game decayed minutes and PP minutes, log last-game/30-game minutes, last-game minus 30-game PP minutes).
  Career rate and games count are left out (history starts 2023-24, so they mean something different each season). Arms: V2, +MEMORY, +ROLE, +both (primary).
- Windows. Already seen when the inputs were chosen: 2026-01..04 (accuracy) and 2026-10-25..11-30 (accuracy). Not seen: (a) 2025-10-07..12-31, fit on 2024-25
  only; (b) 2026-10-01..10-24, fit on 2024-25 and 2025-26; every ROI result. From 2026-12-02 the prospective window is all new.
- Reported: Poisson log loss x1000 against the V2 recipe (all players; and players priced by 2+ books), log loss against the no-vig market at 1.5 and 2.5, slate
  clustered SE. ROI at the 1 pm price, best of all books and best of BetOnline/Novig/Kalshi/Pinnacle (2026-10-01..11-30), and last season's 7 pm ET
  prices to 2026-03-08 (12 books, no exchanges or Pinnacle; BetOnline shown apart): EV 0+ and EV bands, side, month. ROI is taking, not making.
- Reading fixed before running: the candidate earns a shadow proposal if (1) +both beats the V2 recipe by 2+ SE on (a) all players; (2) the priced-player
  point estimate is negative in (a), (b) and live; (3) it is not behind V2 at 1.5 and 2.5 on two-sided lines; (4) EV 0+ ROI is not lower than V2's by more
  than 1 SE on the paired plays, all books. ROI wins alone do not pass it and ROI losses alone do not fail it, except (4). MEMORY alone or ROLE alone are
  reported, not chosen between on the same data.
- Results (`backend/nhl/scripts/research_nhl_sog_memory_role.py`, test beside it; scoring scratch `tmp/roi/{ev74,roi74,c74}.py`; rows
  `artifacts/analysis/nhl/sog_hgb_count_model/memory_role_2026-12-01/predictions.pkl`, git-ignored). Arm BOTH, all against the same V2 recipe refit on the
  same rows (the frozen V2 lacks 3,095 rows of 2024-25 Utah games restored after its freeze; live stored V2 inputs match the rebuilt ones from 11-15).
  - Poisson x1000 vs V2, all players / priced by 2+ books: 2025-10..12 (unseen) -2.19 (0.59) / -2.58 (1.01); 2026-01..04 -1.55 (0.56) / -1.68 (1.10);
    2026-10-01..24 (unseen) -1.50 (1.03) / -2.11 (1.79); 2026-10-25..11-30 -0.43 (0.85) / -0.90 (1.36). 2026 all: BOTH -0.86 (0.66), MEMORY -1.64 (0.56),
    ROLE -0.78 (0.53). Smaller than the -4.4 of P2.73 (inputs chosen on that season); the two pieces do not add up in 2026.
  - Log loss minus market x1000 (V2 / BOTH): 1.5 +2.7 / +1.5, +7.7 / +5.6, +6.8 / +6.8, +4.2 / +3.1; 2.5 +4.1 / +3.2, +3.1 / +3.5, +3.7 / +2.9, +6.9 / +5.4
    (same four windows). Still behind the market. Given the market its weight is 0.42 (0.12) at 1.5 in 2025-10..12, -0.05 (0.16) in 2026-01..04, 0.21 (0.09) in
    2026: something beyond the market at 1.5, not steadily; 2.5 about zero this season.
  - ROI, taking, EV 0+ (V2 / BOTH): 2026 best of all books -0.2 (1.0) / +0.8 (1.0), paired +1.0 (1.0); four books -2.6 (1.1) / -1.7 (1.2); 2025-26 all books
    -1.7 (1.2) / -1.1 (1.2), paired +0.6 (0.9); BetOnline -3.0 / -3.3, paired -0.3 (0.9). Plays V2 liked and BOTH dropped: -3.5 (2.9) and -6.5 (2.4), added +1.5
    and -4.3. By side (2026, all books): Over -2.6 both, Under +2.3 (1.3) / +4.4 (1.3); 2025-26 the sides reverse (Over +0.6 / +1.3, Under -3.3 / -2.8), so do
    not read a side from it.
  - Best group: market soft price (EV 0+ to the other books' fair) and BOTH EV 0+: +3.6 (1.8, 2,999) in 2026, against +1.7 (1.4) with V2; four books +1.9
    (2.2, 1,479) against -0.6; 2025-26 +4.4 (4.8, 714), same as V2. Model only, market not soft: -1.2, -3.0, -1.7.
  - Rules: (1) -2.19 (0.59), pass; (2) negative in all three, pass; (3) ahead of V2 pooled over 2026 at 1.5 and 2.5 and in 2025-10..12; level at 1.5 in
    10-01..24 and 0.4 behind at 2.5 in 2026-01..04 (a seen window): pass, not uniform; (4) paired +1.0 and +0.6, pass.
  - Reading: a real but small accuracy gain over V2 (about 1.5 x1000), worth a shadow; not a market-beating model. Not proposed for promotion.
  - Shadow 2026-12-01: fitted on V2's own frozen frame (90,598 rows, so it differs from V2 only by the added inputs), all 14 live inputs equal to the database
    build on 11-30 (180 rows). 44 runs of 11-16..12-01 scored retrospectively (prospective from 12-02). Grades 11-16..11-30, 13 slates, vs V2 x1000: 1.5 -2.1 all,
    -3.3 two-sided (market 0.6630, V2 0.6671, arm 0.6639); 2.5 -1.0 / -3.7. ROI by EV -10%+ (V2 / arm): 1.5 all books -0.5 (1.0) / +1.3 (0.8), four
    -1.9 / -0.3; 2.5 all -5.1 (1.3) / -4.3 (1.0), four -4.9 / -4.7.
  - EV from -10% (operator 2026-12-01: "from what I saw earlier test with ev should start at -10%"): the grader's `roi.csv` reports every band from -10%.
    Full-data check with the new arm, BOTH at -10..0: SOG 1.5 -0.9 Over / -4.0 Under (2026, all books), 2.5 -8.1 / -1.2; last season 1.5 -0.8 / -9.1.
    V2's earlier -10..0 gain at 1.5 is not there over all 10-01..11-30 (-10..-6 +1.6 (2.9), -6..-3 -0.4, -3..0 -2.6). Review at 12-31.
- Lineups and matchups (operator 2026-12-01: "if a highly ranked lineup is facing a weaker one is that accounted for in another input?"). In V2 only through
  the opponent's shots allowed in its last 10 games (`opp_sa_10`) and home ice. It is not an input as tonight's lineup strength. Tested and no gain: last-change
  matchup ranks (P2.46, 11-16: road top line 1.010 holdout, 0.999 live against V2), situation suppression, line shot rates (P2.44, 11-24), starting card
  (P2.47). P2.73: opponent/team shot volume explained 4.5 points of the market gap but gave +0.43 (0.39) on the holdout. NOT tested: specific opposing line
  identity, and tonight's opponent roster strength after absences.
- Logged SOG suggestions swept 2026-12-01 (operator: "have we looked at all logged suggestions for sog?"). No. Backlog searched by hand with keyword searches
  (not every line read), plus `docs/nhl/model_improvement_log.md`.
  - Not run: (1) bundling: P2.60 (11-16) said to revisit PP unit and game lines "if another SOG contributor turns up"; memory/role is one, so test V2 +
    MEM_ROLE + game lines + PP unit, and + starting card, together; (2) count shape (P2.52 item 6, negative binomial) with the HGB mean at 2.5 and 3.5;
    (3) learned correction on the component total and the PP grid past 120 minutes (P2.52); (4) linemate turn test (11-12) and bet-timing test;
    (5) specific opposing line identity; opponent's depleted lineup (own-team absences and goalie starts were tested 11-24, no gain); (6) which venue
    moves first; (7) top-down soft price as its own study (a P2.73 lead).
  - Due or waiting: short-NHL-stint SOG recheck at month end (P2.33 follow-up); SOG Unders against high shots-against opponents (candidate not built);
    on-net accuracy recheck later in the season (P2.44); role-down Overs as removal candidates (not chosen 11-24); team changers (P2.68, a lead).
  - Improvement log OPEN for SOG (V2): IMP-041, 042, 047, 048, 052, 053, 054, 055: mostly 2.5 Over .50-.70 overconfident (-7.8 to -12.1 points, n 60-83) and
    2.5 Under .40-.45 underconfident (+11.4). Weekly flags only; no test run on the V2 entries. Rule: 4+ weeks; they are at 1-2.
  - Closed with no gain: situation split, tonight's PP minutes, shrinkage, minutes, listed flag, listed-band, road top line, role change, departure audit, line
    rates, suppression, shot quality, goalie and own absences, team changer rule Part 1. Small or partial: game totals, PP unit, starting card (live worse).

### P2.73 Full-data ROI review: every line, every book, October and November (2026-12-01)

- Operator 2026-12-01: "a repeat effort that finds roi improvement beyond removing wagers ... a full analysis of all lines from all books down
  through the four books, not just station wagers"; then "maybe we need to invent a new one. November had a poor record." Research only,
  scratch `tmp/roi/{odds,build,map,fresh,fresh2}.py`; nothing changed in models, filters or the site.
- Data: 465 captures, 10-01..11-30 (59 slates), SOG, Points and Saves quotes of 28 books (Goals, Assists and mainlines not analyzed), joined to
  official results. Snapshots: morning, 1 pm PT, last. Market = median no-vig of the other two-sided books (2+, hold 1.15 or less). Model = the published
  probability that day. Best price across all books, and across BetOnline / Novig / Kalshi / Pinnacle. Thirds: to 10-25, 10-26..11-12, 11-13..11-30.
  Slate-clustered SE. About 200 cuts were read, so 2 SE results are expected by chance.
- ROI, 1 pm. Model EV 3%+: SOG 1.5/2.5 all books +2.8 / -1.8 / -2.6 (all -0.3, se 1.2); four -1.9 (1.4). Points 0.5 +0.4 / -6.4 / -1.7
  (-2.4, 1.8); four -4.8 (1.9). Weakest: Points 0.5 Under, four -6.7 (2.1, 3,013). Every four-book Points line and side blind is negative.
- Books: best of all books over best of four is worth 1-3 ROI points on blind bets (SOG 1.5 Over -3.4 vs -4.8, Points 0.5 Under -3.0 vs -4.2).
- Rotation: SOG 1.5 blind Under +2.0 / +1.0 / -6.1, Over -6.0 / -4.5 / +0.8, so sides do turn. A line's last 3 to 16 slates did not predict its next
  (correlation -0.07 to +0.12); backing the recent winner lost 0.5 to 1.9%. Player, team and opponent recent misses against the market: none
  (correlation 0.00-0.03; a first team cut at +15% was a same-game leak, fixed).
- Timing: morning, 1 pm and last differ little for SOG model plays; Points prices are about 1-1.4 ROI points better later, model plays are not.
- Market against model: no blend weight helps Points 0.5; SOG best at w 0.25 (+2.3, se 1.7, all books).
- Leads: (1) SOG prices at sportsbooks above the exchanges' and Pinnacle's fair: EV 2%+ +5.0 (2.2, 2,047; thirds +7.9 / +7.3 / -2.6), 4%+
  +8.1 (2.9, 1,009; +10.1 / +13.5 / -2.6). Fading in the last third; BetOnline alone -5.1 (50). (2) SOG 2.5 Under above the market: +5.5
  (3.0, 824), positive in all three thirds; mostly Hard Rock and Novig. (3) SOG with model and market both positive, all books +2.3 (1.9, 3,161).
  (4) SOG model EV 3%+ where books disagree +3.6 (2.4), where they agree -6.5 (2.7). Leads were chosen after seeing results: prospective only.

- All EV levels, all books, old models (same day; operator: "why constrain to 3% ev ... look at everything, even the old models").
  Scratch `tmp/roi/{models,evall,cap}.py`; last run by 1 pm PT per slate. SOG V1 and V2 rescored from stored features (trained to 2026-04-15, so
  out of sample; 10-26 on, 34 slates). Hundreds of cuts; leads only.
  - Points 0.5 by book, every side, no model: negative at every book (Kalshi closest, Over -1.7, Under -4.8; BetOnline -6.6 / -6.3). Points 1.5 and
    2.5: nothing clearly positive (Hard Rock 1.5 Over +0.3, 413; Kalshi 1.5 Under -1.8, 4,742).
  - EV band is not "more is better". Points 0.5 published (models mixed, 59 slates): EV 0-6 +2.3 (2.0, 2,376; thirds -0.8 / +0.4 / +5.6), EV 6+ -4.8
    (1.9, 4,793; -3.2 / -8.5 / -4.3), EV -10 to 0 -2.1. Four books: +1.8 (2.3) / -6.5 (1.9) / -3.0. Overs carry 0-6 (all +4.7, 3.7; Unders +0.6).
    At each book EV 0-6: BetRivers +2.3 (Overs only, 557), Kalshi +1.1 (2,032; Overs +6.5), Novig +0.4 (1,875; Overs +2.8), others negative.
  - SOG 1.5 V2: EV -10 to 0 +4.3 (1.7, 1,931; +5.8 / +3.1), EV 0-6 -6.6 (2.0, 1,269; -6.6 / -6.7), EV 6+ -1.2 (2.2, 1,413). Four books
    +0.6 (1.5) / -9.2 (2.4) / +0.7 (2.4). V1 is similar (+1.4 / -4.6 / -1.1). SOG 2.5 V2: -0.1 / -2.3 / -3.8.
  - Old models: SOG formula 1.5 -1.2 / +1.6 / -3.1 and 2.5 +5.3 (3.6, 612) / -11.3 / -6.5; Phoenix 0.5 -10 to 0 +2.7 (3.0), 0-6 -9.2 (4.5), 6+ -1.4.
    None is better than the current model in ROI. Points HGB older versions were not rescored (published days only).
  - Running now: the formula and Phoenix are still written by every run; the other retired SOG shadows stopped 2026-11-16 (operator "Retire all twelve";
    fixed blends, divergence, structural, K180, cold-start arms; the Points per-minute shadow the same day). The 11-29 fix was finding production
    SOG without the retired blend, not restarting shadows.

- Goals and assists apart, 2026-12-01 (operator: "break out points into assists and goals and find if they are both unprofitable"; scratch
  `tmp/roi/ga.py`). Novig only: 0.5 markets that traded, each side at its last taker price before puck drop, before fees; model halves from the
  published goals + assists model at the latest Points capture by 21:00Z. Assists 11-01..11-25 (later days not looked up), goals and Points to 11-30.
  - Every traded side: assists Over -2.8 (2.6, 1,770), Under -2.4 (2.5, 1,611); goals Over -2.5 (3.2, 4,680), Under -0.7 (1.0, 2,766); Points Over -4.1
    (2.3), Under -0.4 (2.6).
  - Model EV 0+: goals +3.3 (3.4, 2,738; Over +5.7, Under +1.0; 11-01..13 +7.4, 11-14..30 +0.2), assists -2.0 (4.0, 1,247), Points -0.3 (2.8,
    1,795). With the current model rescored: goals +1.6 (4.2), assists -2.1 (3.4), Points -0.8 (2.9). Nothing clears 2 SE except goals Under EV 0-6
    published (+2.7, 1.3, 1,023), which is +1.1 (1.3) with the current model. Assist level is still low: model 36.5, market 39.3, hit 39.6.
  - Old Points models: Phoenix runs in every daily run (12-01 8:30: 1,356 rows) and the frozen Phoenix control is graded nightly. The HGB versions
    before 2f08 (HGB V1 and OFFSET, 10-10..10-31; 8cda6061; c940ae2f) were replaced without a shadow. Running beside it: TOTALS_PPU_2S, TOTALS_PPU_3S, role.

- Kalshi goals, assists and Points, shelved Points models, makers and takers, 2026-12-01 (operator: "Yes, pull Kalshi"; "run the shelved
  points models and report there outcomes"; "why there are points markets"). Scratch `tmp/roi/{kpull,kpull2,kscore,shelved,takers}.py`.
  - Kalshi (public API, about 1,430 requests; settled 0.5 markets 10-01..11-30; hourly bid/ask at 1 pm PT; taker buys Over at the ask, Under at 1 - bid; ROI
    before fees, "fee" columns use an assumed 0.07 p (1-p)). Any side: goals -3.8 / -1.8 (Over / Under), assists and Points also negative.
    Model EV 0+ from 11-01: goals -1.7 (2.4, 4,843), assists -3.8 (2.3, 2,721), Points -2.4 (2.7, 2,725); current model -1.1 / -4.5 / -2.3.
    Novig's goals gain did not repeat. Assist level low again (model 32.1, market 34.2, hit 33.8); goals level (15.4 / 15.4 / 15.5).
  - Shelved Points models rescored on the stored pregame features, Points 0.5, best price of all books, 11-01..11-30: log loss minus market x1000
    (market better is positive) 2f08 +8.5 (1.9), 8cda +8.7, c940 +9.0, HGB V1 PP-corrected +11.6, HGB V2 direct repair +20.3, HGB V1 +18.3. None
    beats the market. EV 0+ ROI: 2f08 -1.9 (2.2), 8cda -2.8, c940 -3.3, V1 PP-corrected -0.8 (1.8), V2 -4.7, V1 -6.1, role +4.0 (4.4, 8 slates). On the four books:
    -2.9 / -3.6 / -5.0 / -1.9 / -6.4 / -7.6 / +3.1 (4.7). Every one above EV 6 loses except role (+1.6, 2.7). The 10-24 candidate r1 equals V1 PP-corrected.
    Not scored: per-minute (features not stored after 11-16), relative and other research candidates.
  - Phoenix is not usable as a probability: its 0.5 / 1.5 / 2.5 averages on 12-01 are .541 / .500 / .561 (a 2.5 above a 0.5 cannot be right). Cause not
    investigated. Earlier Phoenix EV rows in this entry (and the frozen control, .555 / .527 / .514) mean nothing.
  - Who earns on Novig (pregame taker trades, settled, 59 slates; P/L by trade, before fees and unit not verified, so ROI only): Points 0.5 takers -4.6
    (2.1; each third -5.3 / -4.1 / -4.1), makers +4.7; SOG 1.5 takers -2.2 (1.5), makers +2.1; SOG 2.5 takers -2.0 (2.1); goals (29 slates) takers +1.1 (1.6),
    makers -0.8; assists (25) takers -0.9 (3.3). Larger trades lost more on Points 0.5.
  - OFFSET+defense: EV 0+ -4.1 (2.4), four books -4.8; log loss +10.7. (Left out above.)

- Novig makers by side and from 10-01, 2026-12-01 (operator: "both sides can't win. which side of points has been winning ... use all since 10-01").
  Scratch `tmp/roi/{sides,mk,mk2,mk3,mk4,mk5}.py`. All pregame straight NHL trades by everyone on Novig (not our wagers) that settled WIN/LOSS, 59 slates.
  - Points 0.5, October / November / both ROI: Over taken +3.7 / -8.8 / -2.9 (2.7); Under taken -15.2 / -2.6 / -8.0 (4.0); Over made +17.3 / +3.0 / +9.3 (4.7);
    Under made -3.7 / +8.7 / +2.8 (2.7). Each trade has one winner; the side that loses in taking is not fixed (Under October, Over November).
    The pooled maker +4.7 is every maker together, so it is not what a newcomer gets.
  - The eight slates were the live ledger only (order books kept since 11-22; Novig keeps no past books). The replay runs from 10-01 off the trade files
    (post 3 h out, Novig no-vig from last taker prices, 1 point margin, $10 payout, filled only by takers who paid more) and is close to the ledger on
    11-22..11-30. Margin 1 point: Points 0.5 +1.3 (3.0; Oct -1.9, Nov +3.6), SOG 1.5 +2.0 (1.8), SOG 2.5 +2.4 (1.8), Saves +1.5 (3.1).
    Margin 2 points (fewer fills): Points +9.5 (5.0; +5.9 / +12.5), SOG 1.5 +6.4 (2.9; +3.7 / +9.6), SOG 2.5 +6.7 (3.0; +8.9 / +3.7), Saves +1.1 (4.8).
    Margin 2 was read after seeing margin 1; a prospective test is needed. DONE 2026-12-01 (operator "yes, add a 2 point margin"): the
    live ledger posts both margins on each market (`margin` column; `summary.csv` apart, never added) from the 12-01 14:30 capture.
    Review with the 12-07 ledger review: ROI by margin and line on markets that have both.
    Pooled, four lines: 1 point +1.9 (1.2; +1.2 / +2.6), 2 points +6.5 (1.9; +5.1 / +7.9), 3 points +8.2 (2.5). Ledger orders regraded from their captured
    books (`mk6.py`, 11-22..11-30, with goals): 1 point +0.9 (2.0; matches the ledger's $65.44), 2 points +2.1 (3.5), 3 points -1.8 (5.5).
    Points +1.3 / +9.9 (6.7) / +4.6. The live books agree in direction at 2 points but are too few to confirm it.
  - Our models as a filter on making (side whose model probability is above the price), margin 1: Points production EV 0+ -1.2 (3.7) against EV below 0
    +7.7 (5.5); 2f08 +0.9 (5.2) against +13.9 (7.5); HGB V1 PP-corrected +4.5 (4.3) against +0.1 (5.9). SOG 1.5 V2 +1.9 (3.4) against +3.1 (3.8); D10/D20
    blend 25/75 +6.3 (3.6) against +0.7 (4.3) (to 11-16). Saves -3.2 against +3.9. No Points model adds to making; the published ones lean the wrong way (within noise).
  - October goals and assists results had never been looked up. The 11-26 one-off study (P2.64) looked up 11-01..11-25 only; goals was then ADDED
    to the daily set (nothing removed). Assists was never in it, by the 11-26 choice to keep it "on demand". Lookup DONE
    2026-12-01 (10,074 of 10,159 saved, 85 not settled, 0 failed); ASSISTS now looked up daily (`HISTORY_TYPES`).

- SOG model against the market, 2026-12-01 (operator chose SOG as the one focus; "you're attacking the price, market side assuming there is little chance
  of improving the model?"). Scratch `tmp/roi/{sm,gap,wf}.py`; read-only. Market = median no-vig of 2+ books at 1 pm PT. Parked until SOG is done: Points,
  Saves, making (the two-margin ledger keeps collecting).
  - Log loss minus market x1000 (positive = worse), rescored V2, 34 slates 10-25..11-30: 1.5 +4.5 (1.9), 2.5 +6.8 (2.4); V1 +5.1 / +7.9; formula +35.6 / +40.3;
    blends +15.7 to +22.3 (their own slates, to 11-16). SOG_PPU +2.6 (3.0) and SOG_TOT_PPU +2.4 (3.4) at 1.5 on 13 slates. This replaces the 11-16 line
    "V2 already beats the market on SOG" (two-sided 0.5963 vs 0.6002), which does not hold over November.
  - Given the market, V2 adds nothing yet: logit weight on V2 +0.10 (0.15) at 1.5, -0.16 (0.19) at 2.5 (market about 1.1 and 1.3).
  - The gap (log market-implied rate / V2 rate; 4,082 player-games, sd 10%): 42% of its variance is predictable from V2's own 20 inputs (out of fold by slate),
    50% with the player's earlier gaps and his teammates' gaps. The market is right on both parts (outcome weight 0.87 (0.17) and 0.88 (0.14); 1 = fully
    right). V2 is low on listed players with little PP time (act/V2 1.036), under 16 minutes (1.045), low shot rates (1.03), no last season (1.06, 142 rows)
    and at home (1.019; away 0.991), and high on high-rate shooters (0.983). Mostly the same direction as P2.60's listed-player patterns.
  - Walk-forward correction learned from earlier slates' market gap (26 slates, 3,223 player-games), Poisson x1000: V2 is +8.1 (2.1) behind the market;
    V2's inputs -2.4 (1.1) against V2, with the player's earlier gaps -3.1 (1.4): about 38% of the deficit. Learned from results instead -1.0 (1.5). A
    research measurement, not a calibration layer: nothing is applied.
  - Reading: the model can be improved toward parity with data already held, not beyond the market on this evidence. Untested: teaching a SOG model the
    market's own rate (a less noisy target than one game's shots) on 2025-26 (odds_history from 2025-10-07), tested on 2026. Needs the operator's go-ahead.
  - What the market uses, 2026-12-01 (operator: "what is the market seeing and using ... likely not last season's price and results?"). Scratch
    `tmp/roi/{when,cand,cand2,cand3,res,res2}.py`; research role, read-only. 4,082 priced player-games, 34 slates.
    - Not day-of news: the morning gap to V2 correlates 0.95 with 1 pm and 0.93 with the last price; V2 is behind the morning price by as much.
    - Gap variance predictable (out of fold): V2 inputs 43%. Added to them: opponent/team shot volume +4.5 points, longer memory +2.9, game lines (81% of
      games) +2.6, PP unit +1.8, recent role +1.1, teammates out (real lineup, an upper bound) +0.6, shot spread +0.5, books listing 0. All 51%. Projected line
      and PP1 (Daily Faceoff, 7 slates, 930 rows) +2.0. The other half is unexplained, persists by player (0.27) and teammate (0.27), outcome weight 0.77 (0.17).
    - Fit on 2024-25 and 2025-26 results only (no prices), scored on 2026, Poisson x1000 against V2: +memory (10/30/80-game decayed and career rates and minutes)
      -2.9 (1.2), +opponent -1.3 (1.1), +recent role -1.3 (1.3), all three -4.4 (1.9) = 2.7 (2.1) behind the market against V2's 7.1. Controls: V2 recipe with the
      same settings 0.0. Log loss vs market: 1.5 +1.6 (2.0) from +4.5, 2.5 +3.7 (2.2) from +6.8. October -, November +: 709 rows +1.8, 3,373 rows -5.7 against V2.
    - Holdout 2026-01..04, all players (24,213 rows, fit before 2026): memory -1.74 (0.41), role -1.36 (0.46), opponent +0.43 (0.39), all -1.42 (0.50).
      So memory and role hold in both windows; opponent does not, and the live size is probably flattered (blocks chosen after seeing the 2026 gap).
    - Weight beyond the market for the new version: 1.5 0.31, 2.5 0.05 (no SE run). Price teaching is set aside; a results-only candidate (memory + role) is
      the next step, to pre-register with its tests. Live inputs rebuilt from corrected logs, not the run's own files: parity still to check.

  - Goals and assists on Novig from 10-01 (59 slates, replaces the 25-29 slate figures above). Taker ROI: goals 0.5 Over -1.3 (3.8; Oct -4.5, Nov +2.2),
    Under +0.6 (1.4), both about 0.0; assists 0.5 Over +1.2 (3.9), Under +2.8 (4.8), both +2.1. Pooled makers: goals 0.0, assists -2.2. Replay, 1 point: goals
    +1.0 (2.0; -1.4 / +3.0), assists +2.5 (3.1; +1.3 / +3.2); 2 points: goals +0.2 (3.0), assists +12.3 (5.5, 394 fills; +13.5 / +11.5). Nothing new started.

### P2.72 NHL player research is thinner than MLB and partly wrong (review 2026-12-01)

- Status: **PROFILE RESULTS FIXED IN CODE 2026-12-01 (operator "Yes, fix NHL"); NEEDS THE OPERATOR'S PUSH.** Reviewed the same day,
  before any load-time fix. `/nhl/players/:id` is public.
- Missing against MLB: the "Today's Market" table (the API can already read `nhl.site_market_lines`); Points; the data
  freshness line; two-step loading; `last_prop_date` (empty for all 1,078 players, so "Recent only" and "Recent first" do nothing).
- Wrong in `fetch_player_profile` (`backend/domains/nhl/repository/queries.py`):
  1. It asks for prop `points`; stored rows are `player_points` (Hintz has 435), so no Points ever show.
  2. Every row is labelled and graded Over on the line nearest 50%, so a 40% Over shows as "over 2.5, 40% confident".
  3. Backup-goalie games are graded as losses (Skinner: 6 of the last 20 games are 0:00 ice time, 0 saves).
  4. A player who did not play shows "pending" forever (Sandin, 14 of 14), against the void rule.
  5. Lines are chosen with no model-version filter; rows of retired and current versions can mix.
- "Training Summary" counts stored predictions, not training rows (one count per line and version), for both the label and the number.
- Fixed: current model version per prop, latest pregame run, the site's lines (SOG 1.5/2.5, Points 0.5); graded on the side the
  model favors; not played or goalie not started is void and skipped by streaks (Saves uses the existing `start_flag` grading rule);
  streaks read up to 20 games per prop; the count section reads "Games Predicted This Season". History starts with the current
  version (SOG 11-15, Saves 11-01). Checked on Crosby, Hintz, Skinner, Sandin, McDavid; 945 NHL tests passed.
- Open: **Points results.** `skater_game_logs_raw` goals/assists/points are NULL by design (Points outcomes live in the
  reconciliation packages) and the API cannot read `skater_points_raw`, so Points show only for games not yet logged. Showing
  Points history needs a decision on storing official goals and assists. Also open: the "Missing" list above except Points.
- `backend/tests` has 9 failures and 8 collection errors, the same without this change (not investigated).
- Also: `stat_derived` (the player's last 20 games, NHL actuals) is fetched but the page uses only its date.

### P2.71 Site marks for players listed out or doubtful (found 2026-11-30)

- Status: **SQL APPLIED AND VERIFIED 2026-12-01 (operator; four checks true, live check read back); PUBLISHER AND LABELS COMMITTED,
  LABELS NEED THE OPERATOR'S PUSH.** Operator 2026-11-30: "Yes, add it", after the cost page mock-up showed the
  site listing players the watch had out. Of the 8 players priced on 11-30 who are not in the box scores (Stankoven,
  Cooley, Sergachev, But, Knuble, Niederreiter, Brazeau, Hayes; MTL-UTA was still live), none had a lineup mark.
- Out list reliability, share who played anyway at the 11:30 run (scratch `tmp/shop/outlist.py`, box scores,
  11-06..11-30, Daily Faceoff from 11-22): NHL.com injured 16 of 691 (2%), scratched 84 of 527 (16%); Daily Faceoff
  injured reserve or out 5 of 257 (2%), day to day 13 of 72 (18%). All listed players, not only priced ones.
- Built: `input_watch.lineup_out` (NHL.com plus Daily Faceoff; watch key `news.lineup_out`), publisher codes
  `LISTED_OUT` and `MAY_NOT_PLAY` (first in priority, every row of the player), page labels. Both sources are
  needed: Cooley reached NHL.com after the 11:30 run, Daily Faceoff had him before it. Dry run on 11-30: 24 rows marked, exactly those 8 players.
- The publisher was held until `20261130_site_market_lines_lineup_note.sql` was applied, because the new codes fail the older
  check. Switched on 2026-12-01 (945 tests passed; dry run on the 5:45 run marks 10 rows). First natural publish: 8:30.
- Fixed with it: NHL.com's CBJ-PIT header lost its "at" on 11-30, so the whole game was skipped (Brazeau and Hayes).
- Open: marks refresh only at the scheduled runs (last 11:30 PT); the late lineup watch does not publish. Depends on the P2.47 and P2.64
  trial captures continuing. Role detail on the site (what changed) is mocked up only (`tmp/shop/book_keeps.html`).

### P2.70 Saves predictions are stored with the line times ten (defect, found 2026-11-30)

- Status: **FIXED IN CODE 2026-11-30 (operator "Yes, fix Saves first"), API live the same day (`45370ef0`); first natural load verified 12-01
  (5:45 run: 44 goalies at lines up to 30.5, no line of 100 or more; live `/saves` returned all 44).** The site's Saves list is empty because `/api/nhl/saves` reads lines 18.5
  to 23.5 and `nhl.predictions` holds 185 to 305 for `goalie_saves`.
- Cause: `load_nhl_predictions_generic.parse_line_from_p_over_col` takes `float("18_5")`, and Python reads the
  underscore as a digit separator (185.0). Columns named `p_over_18_5` began in February 2026: 4,537 of
  4,732 February rows, nearly all of March, and every row since April are affected. The run's own CSVs are right.
- Fix: the loader reads the underscore as the decimal point (`parse_line_from_p_over_col`). The API divides stored Saves
  lines of 100 or more by ten when reading (`/saves`, `/props/today` and the player profile) and `/saves` takes the latest
  row per goalie, game and line. Stored rows are not rewritten.
- Other readers checked: `cli.py` only counts rows; the SOG scripts filter to shots on goal; the player profile used the
  wrong line when picking and grading recent Saves props and is covered by the API fix. The season-2025 market archive
  script (`build_nhl_season_2025_player_prop_market_archive_canonical_index.py`) read 2025-26 rows including February to
  April; not reviewed. Graded Saves results come from the run's CSVs, which are right.
- Checked read-only: 11-30 gives 26 goalies, matching the latest run's CSV on every shared goalie and line;
  11-28, 2026-03-05 and 2026-01-10 also read correctly. `/saves` still offers 18.5 to 23.5 only (the model scores to 30.5).

### P2.69 Public NHL page reads market CSVs last committed 2026-03-07 (defect, found 2026-11-30)

- Status: **OPEN.** Operator screenshot of `/nhl/predictions` on 11-30: "Top SOG Model Edges" empty,
  "Top Points Model Edges" showing last season's games (2025020990 and others) with edges of +70 to +83
  points.
- Cause (checked): the page reads `{sog,points,saves}_with_market.csv` from the API's `/nhl/site/data`,
  which serves the copy in the deployed repo. All three live files are byte-identical to the committed
  ones (game date 2026-03-07). The daily run rewrites them on the Mac only: they carry git's
  skip-worktree flag, so they never reach GitHub. SOG is empty because its rows come from the database
  (2026-27 games) and match no March market line. Points rows come from the CSV itself, so March shows
  as today. For today's date the page applies no `game_date` check.
- Also: `/nhl/exports/odds_history/<date>/` returns 500 for past dates (11-20, 11-28).
  Not caused by the frontend move or the 11-30 push.
- Stopgap coded 2026-11-30 (operator "Yes, start there"), live 13:46 PT (`6c24c0fc`, frontend only): today's view also drops rows whose
  `game_date` is not the selected date, and an empty list says "No current market lines for this date." On the
  live March files it keeps 0 of 1,467 SOG, 650 Saves and 1,614 Points rows. Render built it; the operator
  confirmed both lists show the message on the signed-in page. The SOG evaluation card (latest 2026-02-04) is unchanged.
- Plan (proposed 2026-11-30): `docs/operations/nhl_site_market_publish_plan_2026-11-30.md`. Found while planning: `/api/nhl/sog`
  returns at most 200 players and the page asks once, so 11-30 lost MTL at UTA; Points market
  probabilities in the CSV are not no-vig.
- Step 1 SQL written 2026-11-30 (operator "Yes, start step 1") and applied the same day (verify: all nine true, table empty):
  `backend/nhl/sql/migrations/20261130_site_market_lines{,_verify,_rollback}.sql`.
- Step 2 (2026-11-30): `publish_nhl_site_market_lines.py` written and dry-run; 11-28 market numbers match the weekly
  evaluation on all 1,124 lines. No row written, not wired in (details in the plan).
- Step 3 (2026-11-30): first rows written and read back, started-game writes refused, lane `site_market_lines`
  wired into the daily run. Open: watch the first scheduled slate (12-01), then steps 4 and 5.
- Steps 4 and 5 (2026-11-30): endpoint `/api/nhl/market-lines` and the page change live (`c20452b1`); operator page check done; a manual daily run
  published 516 rows. Open: first scheduled publish (12-01), removing the old static files.
- Likely cause of the history 500: the folder is git-ignored, so the host does not have it.
- Options: (a) page guard: apply the `game_date` check to today too, so old rows never show (frontend
  only; SOG and Points stay empty); (b) publish current rows for the API to read (database or storage),
  a design of its own. Committing the CSVs daily would trigger a paid API rebuild each time.

### P2.68 SOG: players who changed teams and last season's shot rate (research, pre-registered 2026-11-30)

- Status: **RUN 2026-11-30; Part 1 FAILED, Part 2 PASSED: a lead only, no flag.** Rules below were
  written before any result was looked at (commit 1f086103). Operator 2026-11-30: "Yes, run it", after Valeri Nichushkin (COL to CBJ) SOG 1.5: model
  58.5% Over, 51.4% with last season's rate (7.63 per 60) set to this season's (5.25), market midpoint
  51.5%. He has been seen already, so every result is also reported without him.
- No earlier test found (backlog, docs, git log). Reused: the weekly evaluation's graded rows and
  two-sided market, `sog_hgb_features.build`, `sog_hgb_count_model.load_history`.
- Definitions: CHANGER = the team in this game differs from the team in the player's last
  regular-season game of last season; STAYER = the same team. Both need 20+ games last season and 5+
  this season before the game. GAP = last season's SOG per 60 minus this season's (strict prior).
  HIGH = GAP of +1.0 or more, LOW = -1.0 or less, NEAR = between.
- Part 1 (live): graded two-sided SOG rows, 2026-10-25 to 2026-11-28, HGB production only; model
  versions V1 (to 11-14) and V2 (from 11-15) labelled separately. Line 1.5 first, then 2.5 and 3.5.
  Measures: Over hit rate, model and market P(Over), log loss x1000 model minus market (positive =
  market better), SE clustered by player; CHANGER against STAYER in the same GAP group.
  - Key group: CHANGER, HIGH, line 1.5, model 5+ points above the market on the Over.
  - Passes if the key group has 30+ rows, the market beats the model by 2+ SE, and the same holds
    without Nichushkin.
- Part 2 (2025-26, no market): the production recipe refit on 2024-25 rows only, scored on 2025-26
  (the production model trained on both). Ratio of actual to expected shots by group, SE clustered by
  player. Passes if CHANGER HIGH minus STAYER HIGH is negative by 2+ SE, i.e. the model overstates
  changers more than it overstates other players with the same rate drop.
- Use: both passing makes a watch-only flag worth proposing; one passing is reported as a lead only.
  No model change or calibration. GAP and TEAM are the only cuts; no threshold is tuned on results.
- Results (`backend/nhl/scripts/research_nhl_sog_team_changers.py`, read-only, prints only; 8,697
  two-sided graded rows on 33 slates, 8,059 qualifying):
  - Part 1, key group (CHANGER HIGH, SOG 1.5, model 5+ above the market): 33 rows, 10 players; Over hit
    66.7%, model 68.6%, market 59.2%; log loss -11.1 (SE 26.5, z -0.42, model slightly ahead). Without
    Nichushkin 27 rows, 9 players: 70.4% / 70.8% / 61.3%, -16.8 (SE 31.2). V1 19 rows +9.7 (SE 46.3),
    V2 14 rows -39.3 (SE 31.0). STAYER HIGH 5+ above: 176 rows, 58.0% / 66.3% / 57.1%, +0.8 (SE 15.1).
  - All CHANGER HIGH rows at 1.5: 200 rows, Over hit 55.0%, model 52.3%, market 52.4%, +4.4 (SE 7.8).
    At 2.5, key group 19 rows +26.6 (SE 34.9); at 3.5, 7 rows. None passes.
  - Part 2 (2025-26; 46,968 training rows, 36,839 test rows): actual/expected shots, CHANGER HIGH
    0.972 (SE 0.020, 1,639 rows, 79 players), STAYER HIGH 1.067 (SE 0.012); difference -0.095 (SE 0.024,
    z -4.02). NEAR -0.006 (z -0.31), LOW -0.050 (z -1.54). Passes as written.
  - Caveats: in 2025-26 the changers were 3% low and the stayers 7% high, against about 3% high
    overall, so most of the gap is stayers shooting more than expected. Changers average fewer shots
    (1.24 vs 1.66) and lower-volume players may be a cause; not controlled for. Part 2 has no market,
    and the market may already price it. CHANGER LOW at 1.5 had the market ahead (+24.8, z +2.02, 129
    rows), not a pre-registered group and one of many shown, so not evidence.
  - Conclusion: not a reason to skip or fade these plays. Recheck Part 1 when the key group has about
    100 rows.

### P2.67 Within-season role changes for players with no full last season (research, pre-registered 2026-11-28)

- Status: **RUN 2026-11-28, PASSED; wired into the watch 2026-11-29.** Rule, sample and pass bar were fixed before any result was looked at. Operator
  2026-11-28: "Yes, pre-register it", after Roger McQueen (ANA) SOG 1.5 on 11-28. The model
  had 34% Over and the market 45-50%. Daily Faceoff moved him from the 4th line (11-23) to the
  3rd and then the 2nd (11-25 on), on PP2 throughout. His last-5 TOI rose from 12.4 (11-21) to
  14.5 against a season average of 12.6. The station showed Under EV of +15-20%, all of it
  model vs market.
- Gap: the P2.44 role-change read compares last-10 TOI and PP time with last season and needs
  20+ games last season (`ROLE_MIN_PRIOR_GAMES`), so rookies and returning players are never
  read. On 11-28, 72 of 555 slate players with 5+ games this season were skipped by that
  filter, including McQueen.
- Rule W (fixed now, not tuned): among players with 5+ games this season and fewer than 20
  last season, role UP if `feature_toi_avg_5 - feature_toi_season` >= +1.5 minutes and DOWN
  if <= -1.5 (SOG HGB features, the same capture the watch reads). It is TOI only, because
  the features carry no season PP average. The 1.5 threshold is lower than P2.44's 2.5
  because the season average includes the last 5 games. The read uses P2.44's
  `role_read` and its 5-point model-market gap.
- Sample: the last pregame capture before first puck drop on each slate, with quotes up to
  one minute before it, as in `research_nhl_role_change_reads.py` (reused; extended with
  rule W, not replaced).
  - SOG 1.5: 2026-10-26 to 2026-11-27.
  - Points 0.5: 2026-11-01 to 2026-11-27, current Points identities only, labelled by version.
  - Outcomes from postgame reconciliation; two-sided market lines only.
- Measures, traded lines first:
  - Points 0.5: role UP with the model 5+ below the market (the McQueen case). Hit rate,
    model and market P(Over), log loss x1000 model minus market (negative = model better),
    and the model-side play's ROI at $10 and the no-vig price (the removal-candidate
    grading).
  - Same measures for SOG 1.5, and for role DOWN.
  - SE clustered by player.
- Pass bar for adding rule W to the watch as a removal-candidate group: on role UP with the
  model 5+ below the market (Points 0.5 and SOG 1.5 pooled), the market beats the model on
  log loss by 2+ SE. Otherwise it is reported as watch-only information, or nothing if there
  are fewer than 30 rows.
- Not in scope: a model change or calibration (no calibration without operator approval).
  Daily Faceoff line slots (captured only from 11-22) are reported alongside, as forward
  information only.
- Results (run 2026-11-28; `research_nhl_role_change_reads.py --start 2026-10-26 --end 2026-11-27
  --points-start 2026-11-01 --rule-w`, outputs in `tmp/role_change_reads_p267/`): **PASSES the bar.**
  Rule W reads 1-26 players a slate (median 5). Points rows on the old count HGB (`94e75216…`,
  11-01) dropped; goals+assists versions kept and labelled (`418ddd39…` 21 of the 27 key Points
  rows, `c9ac141d…` 4, `369f3919…` 2).
  - Pooled, role UP, model 5+ below market: 38 rows, 15 players. Over hit 52.6%, model 34.0%,
    market 43.0%; log loss x1000 model minus market +77.0 (SE 32.6, **+2.36 SE**). The
    model-side Under at the no-vig price: -14.0% ROI (SE 14.0), -$53 at $10.
  - Points 0.5, UP, model 5+ below: 27 rows, 13 players; Over 55.6%, model 30.2%, market 39.8%;
    +96.6 (SE 41.8, +2.31 SE); Under -26.1% ROI (SE 17.9), -$70.
  - SOG 1.5, UP, model 5+ below: 11 rows, 7 players; Over 45.5%, model 43.2%, market 50.7%;
    +29.0 (SE 37.9, +0.8 SE); Under +15.6% ROI (SE 33.9), +$17. Not separately informative.
  - Role DOWN, model 5+ below (Points 11 rows, SOG 4): no signal (+53.1, SE 69.6; -0.9, SE 89).
  - Caveats: 15 players, a few repeat (Caulfield, Del Bel Belluz, Gustafsson 4 lane-rows each);
    the pass rests on Points. P2.44's own Points "model behind" read in the same run: 367 rows,
    model 39.9% vs market 46.4% vs 47.4% hit, the same direction.
  - Per the bar, rule W qualifies as a removal-candidate group (Points 0.5 Under on role UP with
    the model 5+ below). Daily Faceoff slots not yet joined (forward information only).
- Wired 2026-11-29 (operator "Yes, wire it in"): `input_watch.rookie_role_changes` (shared with
  the research script), report subsection and Highlights line, removal candidates on role UP
  only, tallied separately as `removal_grades.rule_w`; contract "Role changes for players with no
  full last season". First graded slate: 11-29 (graded on the 11-30 watch). Open: judge the
  live record at the 12-07 review alongside the P2.44 removal tally.

### P2.66 Top-down price edge and model agreement (research, pre-registered 2026-11-24)

- Status: **OPEN; groups fixed before any result was looked at.** Operator 2026-11-24: the model's
  objective is "to reach parity with the market win rate and then find its differences. those
  differences are then evaluated for edge. another was to have another agreement check with the
  market to bolster confidence"; parity is judged on win rate ("it doesn't need to agree with every
  prediction"); "start with nhl". Top-down (the operator's point): the edge comes from a book price
  better than the sharp consensus; the model is the confidence check.
- Plays (reused unchanged from P2.55, `research_nhl_qualified_plays_vs_market.py`): SOG 1.5 / 2.5 /
  3.5 and Points 0.5 / 1.5, Over and Under; price = best of BetOnline, Novig, Kalshi, Pinnacle in the
  last observation at or before 1 PM PT and 30+ minutes before the start; market fair = median
  proportional no-vig of the other books quoting both sides (2 or more), dropping pairs that sum
  above `two_sided_lines.HOLD_CAP` (exchange placeholders, P2.61; added before running, as the P2.62
  study did -- P2.55 predates the fix).
- Models, current production only, versions kept apart: SOG `NHL_SOG_COUNT_HGB_V2` and Points
  `2f0824cf`, each slate's own production predictions, slates 2026-11-16..11-23 (window A); and SOG V2
  rescored 2026-10-25..11-14 (P2.51 live rows; window B, reported separately).
- Groups (fixed):
  - Price edge (top-down): market value of the price = market fair x decimal price - 1. PRICE EDGE
    >= +2%; THIN 0 to +2%; NONE < 0.
  - Model agreement, the model's value of the same price = model probability x decimal - 1:
    AGREE >= +2%; MIXED 0 to +2%; DISAGREE < 0.
  - Main cells: PRICE EDGE x AGREE / MIXED / DISAGREE; context: THIN and NONE x the same.
- Measures per cell, by lane, line and side, traded lines first (SOG 1.5, Points 0.5): plays, per
  slate, won %, price implied %, market fair %, model %, ROI at the price, z of won vs market fair.
  W/L by level: every priced play, then only plays whose own book quotes both sides. Parity (win
  rate): on two-sided lines, the side each favors -- won % of the model's favored side vs the
  market's favored side.
- Reading rule (fixed): measurement only. A cell is a candidate only if PRICE EDGE x AGREE wins above
  its market fair and above PRICE EDGE x DISAGREE; any rule is then confirmed forward from 2026-11-25
  to the 2026-12-07 review before use. No filter, calibration or model change from this study alone.
- Results 2026-11-24 (`backend/nhl/scripts/research_nhl_topdown_agreement.py`, read-only; output
  `artifacts/analysis/nhl/topdown_agreement_2026-11-24/`). Window A: 7 graded slates, 5,932 priced
  plays (Points 3,694, SOG 2,238); window B: 21 slates, 5,519 SOG plays.
  - Parity, win rate of the side each favors on every player-line (operator: "it doesn't need to win
    on the same side as the market just overall win rate"), model vs market: A Points 0.5 59.6 vs 59.0
    (972 lines), Points 1.5 82.8 vs 82.8, SOG 1.5 54.6 vs 55.4 (630), 2.5 58.8 vs 60.6, 3.5 67.3 vs
    68.3; B SOG 1.5 54.9 vs 55.6 (1,546), 2.5 57.7 vs 58.5, 3.5 61.5 vs 58.6. Points is at parity;
    SOG is within about 1-2 points below. Same side on 80-100% of lines; where they differ the model's
    side won 52.3% (Points 0.5, 130) and 48.0% (SOG 1.5, 127).
  - Top-down cells (won / market fair / ROI at price): A PRICE EDGE x AGREE 221 plays 33.0 / 40.7 /
    -17.1% (z -2.39), x DISAGREE 547 26.0 / 27.1 / +1.4%; B PRICE EDGE x AGREE 375 44.5 / 47.4 / -1.6%
    (z -1.1), x DISAGREE 586 42.2 / 45.0 / -1.7% (z -1.4). Own-book-two-sided level the same. THIN and
    NONE cells win at about their market fair, below the price.
  - Reading (rule fixed before running): no candidate. A price better than the other books' median
    wins less than that median says, in both windows: the outlying price is more often right than the
    consensus of the others. Model agreement does not lift it (A: below DISAGREE's z; B: equal). The
    "price edge" plays are mostly longer prices (implied about 38-45%).
  - Open, not run (would need its own pre-registration): a sharper reference than the all-book median
    (Pinnacle alone, or exchanges), and timing (price vs the closing consensus, i.e. CLV) -- the
    station's CLV fields measure the latter.
  - Operator 2026-11-24: the station builds fair prices from custom weighting sets (Exchanges
    global: Kalshi 10, Novig 10, Polymarket 5, ProphetX 5; others for props, mainlines and models). The
    weekend before, using them top-down, mainlines with edge over 1% were very few (counts rose only
    near 0.2%); props at 2% gave about 20-25 across NFL and NBA -- "ev/edge is disappearing and winner
    selection more important than ever". Next top-down test, if run: rebuild the operator's prop
    weighting sets (weights from the operator; Polymarket is not in our captures) and report by edge
    band (0-1, 1-2, 2-3, 3-5, 5%+), pre-registered.
  - Sharp books we do not capture for props (operator 2026-11-24: Polymarket, Betfair Exchange,
    Betfair Sportsbook, Bookmaker), checked 2026-11-24 without spending credits:
    - Polymarket: in The Odds API (`us_ex`: `polymarket`, `polymarket_us`), which our captures already
      request (`odds_regions.NHL_ODDS_REGIONS` = us, us2, us_ex). It appears in 224 November captures,
      for NHL `h2h` and `totals` only, never props. Polymarket's own public API (gamma) lists NHL game
      events with moneyline, spreads and game totals (VGK-EDM 11-24: 15 markets) and season futures --
      no player props. Polymarket US was not checked separately.
    - Betfair Exchange / Sportsbook: in The Odds API under `uk`, `eu`, `au` only; its docs say player
      props are "mainly limited to US sports and US bookmakers". Confirming NHL props there needs one
      paid event call; made 2026-11-24 (operator: "Yes, check Betfair"; 1 credit in all, scratch
      `tmp/betfair_check/`): VGK-EDM 11-24, bookmakers `betfair_ex_uk,betfair_sb_uk,betfair_ex_eu`,
      `player_shots_on_goal,player_points` returned no bookmakers (0 credits); `h2h` returned
      Betfair Sportsbook and Exchange (UK) prices (1 credit). Betfair is in the feed for NHL main
      lines, not props. Betfair's own API needs an account and application key.
    - Bookmaker (bookmaker.eu): not in The Odds API; no public feed known. LowVig (`us`) is listed.
    - So for NHL props the station's Polymarket and Betfair weights have no counterpart in our data,
      and a rebuilt weighting set would leave them out.
    - LowVig and BetOnline share one prop source (Prop Kingz; operator 2026-11-24), so they are one
      opinion, not two. In our captures LowVig has NHL `h2h` and `totals` only (224 November captures),
      no props, so the P2.66 prop study counted BetOnline once; a main-line consensus must count the
      pair as one source.
    - Owls Insight (owlsinsight.com), checked 2026-11-25 from its public pages (operator: "Yes, check
      it"); nothing bought. Live NHL prop books: BetMGM, Caesars, DraftKings, FanDuel, Kalshi, Novig,
      Pinnacle (mostly what we already capture); Betfair not listed; Bookmaker refreshes every 25-60
      minutes, NHL props not stated; BetOnline native feed only. Historical: NHL prop snapshots
      Mar 1-Nov 23 2026 (books named: DraftKings, FanDuel, Caesars); NHL prop closes Sep-Nov 2026
      only; the 2022-2026 prop-close archive is NBA and MLB; NHL prop results not in the files.
      Personal use only. Reading: no sharp-book gap filled and no history before ours; not pursued.

### P2.65 Novig order books and taker flow (trial, 2026-11-22 to 2026-12-31)

- **Open for the 12-07 review (raised 2026-12-06): model agreement on maker fills is not tracked.**
  Maker fair is the Novig book midpoint; neither ledger stores the model's probability or edge.
  On 12-06, 6 of 15 late live orders bid an Under above the model's own Under probability
  (Carlsson -6.9 points), and the largest model edges were bid at market (Dahlin, model 62.9% vs
  bid 51.5%). Hand tally of 12-06 fills: model for 2-1 (Dahlin pending), model against 0-1.
  Operator lean: add the model probability and edge to both ledgers and split the paper fills
  back to 11-22 by model for / against; decide 12-07. Operator 12-07: decide after the ledger checks.
- **Decided 2026-12-07 (operator "Yes, build it"): built.** `novig_paper_maker.model_columns` adds `model_p`, `model_edge`,
  `model_file` to paper and live orders from the latest 8rain upload file at or before posting (99%+ of SOG/Points/Saves
  orders matched; goals blank); `summary.csv` sets model_for / model_against. Backfilled paper 11-22..12-07 and live 12-04..12-06
  (`tmp/roi/backfill_maker_model_columns.py`, columns added only). The live 12-06 edges match the hand tally (Rust +15.0,
  Dahlin +11.3, Caufield +4.5, Frondell +4.0, Malkin -1.75).
  - Paper fills 11-22..12-06, 1-point orders (`tmp/roi/review_1207_model_split.py`): model for 1,136 fills +$24.6 (+0.5%,
    SE 2.6); against 878 fills -$34.7 (-0.9%, SE 2.8); no model (goals) 585 fills +1.1%. By line: SOG 1.5 for +2.1 vs against
    -7.4; SOG 2.5 +6.9 vs +1.5; Points 0.5 for -3.5 vs against +4.5 (Points model was 2f0824cf until 12-06); Saves -5.6 vs
    +6.8. Edge bands not ordered (0..5 +3.1, 5..10 -4.7, 10+ +3.8). Reading: no split clears 1 SE; SOG leans with the model,
    Points and Saves against it. Watch forward by line before any skip rule.
- 12-07 review, ledger checks (paper ledger 11-22..12-06, 14 slates; scratch `tmp/roi/review_1207_{ledger,refill,refill_read}.py`,
  rebalance rerun `tmp/roi/review_1207_rebalance.txt`). Profit only; markouts for the skip and goals groups were not rerun.
  - Margin, outcomes posted at both (12-01..12-06): 1 point 915 fills, -$51.4 (-1.1%); 2 points 393 fills, +$2.3 (+0.1%).
    By line, 2 points beat 1 on Goals (+5.9 vs -3.3), SOG 2.5 (+10.9 vs +6.5), Saves; worse on SOG 1.5 (-5.2 vs -0.4);
    Points equal (-6.2 vs -6.1). Six slates, fills about 0.4x; no decision, keep both posted.
  - Skip filter (tag only): kept 2,896 fills +$42.7 (+0.3%); role down Over 40 fills -$3.2 (-1.9%); unexplained gap 56 fills
    -$3.0 (-1.1%). After 12-01 both skipped groups made money (+4.2%, +6.2%; 24 and 18 fills). Too small to stop posting them.
  - Fills after the 12-01 taker fee, 1-point orders: fill rate 25.4% (11-22..11-30) to 15.0% (12-01..12-06), lower on
    every lane and side (Points Under 35.4 to 16.3%, SOG Under 44.1 to 32.2%, Goals Under 28.3 to 13.9%). Consistent with
    the fee; the before/after split cannot rule out other causes. ROI -0.6% after vs +0.9% before.
  - Anytime goals lane (11-27..12-06): 607 fills, +$70.6 (+1.7%), $7.06 a slate vs SOG +$86.2 (+1.6%), $8.62; Points
    -$91.9 (-4.0%); Saves -$30.8. Goals Unders carry it (516 fills +2.2%); Overs fill 2.5% of orders, -6.7%.
  - Points refills forward (replay R with large-taker reloads, now 09-29..12-06): 11-26..12-06 +$70 on 4,747 added
    contracts, +1.5 c each (0.2 SE), Under +$96, Over -$26. The 10-28..11-25 lead (+$2,983, 3.1 SE) did not repeat.
  - Ledger vs replay (static, 1 point, Points/SOG/Saves): 11-22..11-30 replay -2.6% vs ledger -0.9%, daily ROI
    correlation 0.74; 12-01..12-06 replay +0.1% vs ledger +0.7%, correlation 0.36. Same direction; the replay is a fair guide.
  - Rebalancing rerun: half-point move minus static +$441 (SE 303) on the 12 added slates 11-24..12-06, +$465 (SE 569) on
    the 55 earlier slates; full point +$10 / -$282. Half a point leads in both windows, about 1.5 SE forward; static
    lost -3.3% on the added slates.
  - Rule W (P2.67) live from 11-29: removal candidates went 6-9, -$46 if backed (removing them saved $46). P2.44
    removals since 11-06: 221-224, -$304 over 29 slates.
  - P2.66: the 11-24 reading found no candidate cell, so there is no rule to confirm forward; nothing run.
- **Pre-registered 2026-12-07 (operator: "pre-register half-point"), before any forward slate: half-point rebalancing vs static.**
  - Question: does moving the line half a point per full fill (``--shifts`` 0.005) earn more than resting static (0)?
    Earlier: +$465 (SE 569) on 55 slates to 11-23 and +$441 (SE 303) on 11-24..12-06, both read before this registration.
  - Data: forward slates only, 2026-12-08 on (games by ET date), through the P2.65 trial end (12-31). The replay unchanged:
    `research_nhl_novig_paper_maker.py --margins 0.01 --shifts 0,0.005` (posted 3 h out, fair = last taker no-vig, margin
    1 point, $100 payout per side, takers on both sides in time order, sizes not refilled, lanes Points 0.5, SOG 1.5/2.5, Saves).
  - Measure: per slate, profit at 0.005 minus profit at 0; total and SE = sqrt(slates) x SD of the daily differences.
    Reported beside: ROI and fills for each, and the difference by lane (descriptive only).
  - Rule (fixed): a candidate for the paper ledger only if, with 20+ forward slates, the difference is above 0 and at least
    2 SE. Otherwise no change. Interim reads (weekly review) are reports only; no early stop and no change of shift, margin,
    window or lanes. Reader: `tmp/roi/half_point_forward.py <replay out dir>` (prints PASS or NOT YET / FAIL; dry run on
    11-24..12-06 reproduces +$441, SE 303).
  - Not in scope: the live maker (one line, one side; no rebalancing possible) and the 2-point margin.
- Operator 2026-11-22: a claim that Novig is backed by syndicates and a side "unproportionally
  loaded" shows their position; the operator's screenshots (Tage Thompson 3+ SOG) showed resting
  money under "3+ Yes" ($300-$403 per level) that is No-side makers (confirmed on the Make tab:
  a Yes order at 54.5% shows as No at 45.5%), and the No-side maker moving about 3 points as the
  price moved toward Yes. Matched money is always two-sided, so the testable signals are the
  resting stack by side and the side takers buy, against the price and the result.
- Found: Novig's public API (no key) lists every open market with player and line and serves
  order books to depth 20; data.novig.com publishes every trade daily with TAKER and MAKER rows
  (from 2026-08-03; 11-21 had 25,386 NHL taker trades, $1.88M taker stake, 7,538 SOG, 1,445
  Points). Trade files carry market IDs only; the public market list maps them while markets are
  open, so mapping starts with our first capture (2026-11-22).
- Done: `backend/nhl/scripts/collect_nhl_novig_books.py` (tests `test_collect_nhl_novig_books.py`),
  step `08_novig_books_trial` and the late lineup watch. First capture 2026-11-22 22:14Z: 2,342
  NHL markets listed, 5 slate events still pregame, 388 books, 5,633 resting orders.
- API key (operator: "api key might be worth doing"): Novig's first key is a management key that
  can fund subaccounts and read every wallet; keep it out of the pipeline. Plan: the operator
  creates it in the web app and keeps it in a password manager, then makes a `trading::read` key
  (signed request, scripted for the operator to run); only that key goes in `backend/.env`. With
  it, the history endpoint maps trade files back to 2026-08-03 (about 22 GB of daily files to
  stream; check bandwidth and Novig's terms first).
- Key done 2026-11-22: the operator created the management key and ran
  `setup_novig_read_key.py` (paste mode; the key was not written to disk; one paste landed in
  zsh history and the operator removed it). Read key saved to `backend/.env`; history check OK.
  `GET /v3/history/markets/{id}` returns player, line and each outcome's settled WIN/LOSS (Mark
  Stone 2.5 SOG: Over LOSS, Under WIN), so past trades grade without our reconciliation.
- Backfill approved ("Yes, run it"): `backfill_nhl_novig_history.py --first-date 2026-09-25`
  (58 trade days, about 11.6 GB streamed; about 850 modelled NHL markets traded per day, about
  40,000 lookups at 4 per second). Resting depth has no history; that test builds forward from
  the captures.
- Backfill done 2026-11-22: 58 trade days (09-25 to 11-21; 09-25 had no NHL trades), 22,764
  modelled markets looked up with 0 failures (SOG 10,006, Points 6,042, Total 2,820, Spread 2,345,
  Saves 1,161, moneyline 390), 390 events. 22,598 settled WIN/LOSS, 17 open, 149 player props
  settled at a fraction (95 SOG, 50 Points, 4 Saves; looks like void at a price, unconfirmed).
- First readout 2026-11-22 (scratch `tmp/novig_probe/pregame_close.py`): taker price = cost/qty;
  1,157,455 taker rows mapped, 79% pregame ($115.7M payout). Last pregame taker price per outcome
  vs result: Over and Under closes sum to 1.015 median (about 1 point per side). Close minus win
  rate: SOG 1.5 Over +1.9 (n 4,573), Under +0.2 (3,532); Points 0.5 Over +1.7 (4,535), Under +1.8
  (3,141); moneyline +0.2 (763); Saves Over +3.1 (1,072). The close is close to calibrated after
  the spread; the first pregame price scores the same as the close (Brier equal to 0.001), so the
  average price barely moves before puck drop. One standard error is about 0.75 point at n 4,500.
- Taker flow 2026-11-22 (operator "Yes, run both"; scratch `tmp/novig_probe/taker_flow.py`), pregame
  only, two-sided markets, heavier taker side vs its close: no lane shows the heavy side beating
  its price. Props run the other way: Points 0.5 -1.8 points (n 2,548), SOG 1.5 -0.4 (3,354; -2.6
  at 90%+ one-sided), Saves -3.6 (736). Big tickets (top 1% of single-trade payout per lane: SOG 1.5
  $616+, Points 0.5 $513+): their side won 4.3 points under its close on SOG 1.5 (n 933, 2.6 SE)
  and 8.6 under on Points 0.5 (n 335, 3.2 SE), for Over and Under alike and in both October and
  November. At their own fill prices, big tickets returned -4.4% (SOG 1.5, $777k staked) and -14%
  (Points 0.5, $216k) vs -2.0% and -3.7% for the rest; moneyline big tickets -5.6% ($13.2M, about
  390 games). Large prop takers at Novig look recreational, not sharp; many cells were tested, so
  only the Points 0.5 big-ticket result is clear of chance.
- Model vs Novig close 2026-11-22 (scratch `tmp/novig_probe/model_vs_close.py`): production p_over
  at the time (weekly-evaluation cache) vs Novig no-vig close, joined by player name and ET slate
  date; markets with both sides traded pregame; our grading agrees with Novig's on 99.7-99.9%.
  Points 0.5 (n 1,870): log loss model 0.6888, Novig 0.6704, same-book consensus 0.6715; joint fit
  Novig 1.29 (SE 0.19), model -0.03 (0.15): the model adds nothing to Novig, as in the Points gap
  work. SOG 1.5 (n 2,815): model 0.6837, Novig 0.6788; joint fit Novig 0.71 (0.18), model 0.34
  (0.10). Where the model is 10+ points above Novig the Over won 59.1% vs Novig 52.3% (n 252);
  10+ below, 41.0% vs 49.1% (n 310). Corrected the same day: these SOG rows mix three production
  generations, and the added information is the retired baseline only (10-10..10-24, n 879: model
  0.50 (0.12), Novig 0.17 (0.29)). HGB V1 (10-25..11-14, n 1,465): Novig 1.51 (0.34), model -0.15
  (0.24); HGB V2 (11-15..11-21, n 471): Novig 0.83 (0.53), model 0.10 (0.39). The current SOG model
  adds nothing measurable to Novig's close. Measurement only; a blend is calibration-type.
- Bet-time test 2026-11-22 (operator "yes run it"; scratch `tmp/novig_probe/model_vs_bettime.py`,
  `bettime_robust.py`): Novig no-vig from each side's last pregame taker price 3h and 1h before
  puck drop; $1 on the model's side at that side's taker price. SOG 1.5 with model 10+ points from
  Novig, 3h: n 475, 41 slates, won 59.4% at 53.0% paid, +6.4 points (SE 2.3), ROI +12.7%; 1h
  similar (+6.1, n 516). It held by month, picked-side liquidity, price staleness, direction, and
  without the 10 most frequent players. By generation it is the retired baseline: baseline 3h +7.4
  (n 354, 15 slates; half its rows were 10+ from Novig); HGB V1 +4.7 (SE 5.1, n 92); HGB V2 -0.7
  (SE 9.4, n 29). The HGB models disagree by 10+ on about 7% of rows. Points 0.5 at 10+: -3.4 (3h,
  n 223), mostly model Unders. No filter for the current model is supported; October Novig prices
  were barely informative (coefficient 0.17), so the baseline result may reflect a thin early
  market, not a model edge. Recheck HGB V2 at 10+ gaps as the season adds slates.
- Early-season window 2026-11-22 (operator "yes run it"; scratch `tmp/novig_probe/formula_vs_novig.py`):
  the baseline formula kept scoring as a shadow from 10-25 (`artifacts/operational/nhl/sog_formula_shadows`,
  23 slates to 11-16; latest run per slate; its production column equals the HGB rows). SOG 1.5, 3h
  before puck drop, formula 10+ points from Novig: to 10-24 +7.4 (SE 2.6, n 354, 49% of rows);
  10-25..11-07 -3.8 (2.9, n 302, 41%); 11-08..11-16 -3.0 (3.7, n 186, 41%); 1h the same pattern.
  Joint fit, formula coefficient 0.49 (0.13) then -0.12 (0.15) then -0.34 (0.19); Novig 0.15, then
  1.35, then 1.90. Weekly Novig SOG 1.5 close gained nothing over the base rate until mid-October
  (09-28 -0.010, 10-05 0.001, 10-12 0.005, 10-19 0.014, 10-26 0.020 log loss), at similar dollar
  volume. The formula disagreed as often after 10-24, so the edge closed because Novig's prices
  became informed in late October, not because production moved to HGB. One season, 15 early
  slates; Novig history starts 2026-08-03, so earlier Octobers can only be checked against other
  books' history (2023 on).
- Earlier Octobers 2026-11-22 (operator: "I think you'll find we already have"). Existing work:
  MLB strikeouts 2024-26 (MLB Post-Phase-6 Backlog, 2026-11-20): model departures fully right in
  April (0.98) and in a pitcher's first 0-4 starts, fading later; the same early-window pattern.
  NHL, from existing files: the 2025 HGB SOG replay vs BetOnline no-vig
  (`tmp/sog15_replay_2025_betonline.csv.gz`, 5,522 rows, 10-07..03-08): to 10-24 BetOnline 0.89,
  model 0.11 (SE 0.24), 10+ gaps +2.9 (SE 4.9, n 104); no early window in 2025. Formula vs
  BetOnline by month (`tmp/nhl_sog_base_vs_betonline_monthly.csv`, log loss only; its ROI columns
  hold inf values): SOG 1.5 October 2025 formula worse by 0.022, October 2026 better by 0.022. So
  October 2026's uninformed market was not Novig-only and not every October. Novig's average Over
  price matched the Over rate in early weeks (10-12: 0.508 vs 0.504), so the miss was who shoots,
  not the league level. Seasons 2023 and 2024 have no early-season model-vs-market file; a
  strict-prior formula replay against the stored odds would be needed.
- FanDuel vs Novig 2026-11-22 (operator: FanDuel is an originator; scratch
  `tmp/novig_probe/fanduel_vs_novig.py`): FanDuel's last pregame quote in `odds_observations`
  (closing captures included) vs Novig's last pregame trades, joined by player name or teams and
  start time, 09-28..11-21. FanDuel posts Points 0.5 as an Over-only alternate and SOG 1.5 often
  only as an alternate, so each price is refit alone (level and scale) before comparing. SOG 1.5
  (n 2,181): AUC Novig 0.576, FanDuel 0.564; joint Novig 1.19 (0.35), FanDuel -0.13 (0.34).
  Points 0.5 (1,896): 0.613 vs 0.607; joint 1.66 (0.50) vs -0.39 (0.44). Moneyline (273 games,
  both no-vig): 0.653 vs 0.660, logits correlate 1.00, joint undecided. Novig props are at least
  as informed as FanDuel's and carry what FanDuel knows; props correlate 0.86-0.96. FanDuel SOG
  was also uninformed to 10-24 (gain over base rate 0.001 vs Novig 0.003, then 0.015 vs 0.017),
  so the early-October SOG miss included the originator. Which venue moves first is not tested.
- Maker returns 2026-11-22 (operator "sure, run it"; scratch `tmp/novig_probe/maker_returns.py`,
  pregame trades saved to `tmp/novig_probe/pregame_trades.parquet`): a MAKER row holds the side
  opposite its taker; ROI = payout on wins / stake - 1, all makers pooled, gross. Third-party fee
  guides (2026) say pregame straight trades carry no fee on either side; not confirmed with Novig.
  Pregame maker ROI (SE from per-market P&L, games not clustered): Points 0.5 +7.6% (2.4; $907k
  staked), Saves +12.4% (3.8; $1.29M), SOG 1.5 +2.1% (1.8; $6.34M), SOG 2.5 +1.5%, moneyline +2.7%
  (1.9; $28.2M), totals +2.7%, spreads -1.3%. Points 0.5 makers: Over +10.6%, Under +6.0%; same
  before and after 10-24 (+7.5/+7.6%); positive at every fill size and lead time; 67% of 55 slates
  positive (median +4.9%). SOG 1.5 makers: Under +3.3%, Over -0.7%; fills under 1h before puck
  drop -2.9% (2,765 markets). Saves makers: Over +18%, Under +10%. Limits: pooled makers include
  whoever sets the price, so a new maker's fills would be selected against it; capacity is small
  (Points makers' pooled profit about $69k in two months); posting needs a trading key, not the
  read-only one. A paper-maker replay (resting order at a chosen price, filled from the trade tape
  and book captures) would test what a new maker would actually get.
- Paper-maker replay 2026-11-22 (operator "yes build it"; operator's concern: a small maker gets
  picked off by bigger ones). `backend/nhl/scripts/research_nhl_novig_paper_maker.py` (tests
  `test_research_nhl_novig_paper_maker.py`; output `artifacts/analysis/nhl/novig_paper_maker/<date>/`).
  At T = start - 3h (or 6h), fair = Novig no-vig from each side's last taker price; rest both sides
  at fair minus a margin, $100 payout each, until start (or start - 1h); filled only by real takers
  who paid more than our offer (equal price = behind the queue), scored on the settlement. 6,733
  markets (Points 0.5, Saves, SOG 1.5 and 2.5), 3h to start:
  - Margin 0: fill rate 62%, ROI -0.3% (SE 0.9). Filled orders won at their price (50.3% at 50.5%):
    resting at fair breaks even; no sign of being picked off on average.
  - Margin 1 point: fill 41%, ROI +2.6% (SE 1.3), $4,557 profit on $178k staked; 2 points: fill 22%,
    +4.5% (2.0); 3 points: 12%, +6.9% (3.0). Margin 1 by lane: Points 0.5 +3.6% (3.4), Saves +2.9%
    (4.3), SOG 1.5 +2.0% (2.0), SOG 2.5 +2.7% (2.5). Positive before and after 10-25; 57% of 53
    slates positive, median +$84 a slate, worst -$656.
  - Cancelling 1h before start lowered fills and returns (margin 1: +1.9%), so late fills did not
    hurt here. Posting at 6h: margin 1 +2.7% (1.5); Saves turned negative on 256 markets.
  - Limits: a taker who passed at the old price might have traded at ours (fills are a floor);
    other makers could step ahead of us by a cent (fewer fills, not losses); profits are small in
    dollars because fills are capped by taker flow. Fees assumed zero pregame (unconfirmed).
- Daily paper-maker ledger 2026-11-22 (operator: "build that"; the operator is new to making and
  will learn on paper, then with small real orders on one line). `backend/nhl/novig_paper_maker.py`
  (tests `test_novig_paper_maker.py`), run by the collector after each capture; the replay now
  shares its fill rule. Contract: "Novig paper-maker ledger". Fees confirmed from Novig's own
  market listings (`fee.charged: WHEN_LIVE`, coefficient 0.06): pregame trades are free. Voids:
  `voids: FMV` (settled at fair market value), the 149 fractional settlements in the backfill.
  Order API: `tif` GTC, GTT (expires after `ttl`), IOC, FOK, PO (post-only, optional `ttl`), so a
  maker-only order can expire at puck drop. The app does the same (operator screenshot 2026-11-22,
  "Make Order Duration"): default "Game Start" (active until the game starts), or a custom
  duration from placement. Novig also
  runs a paper exchange (`api.paper.novig.com`). First slate 2026-11-22: 198 orders on 99 markets
  posted from the 22:14Z and 22:30Z captures (posted the same evening from those saved captures,
  using only data captured then). Graded 2026-11-23 automatically: 40 of 196 scored orders filled,
  +$19.48 on $173.03 staked (one slate, 3 games; 29 of 40 fills on the Under/No side). Queue rule
  (operator 2026-11-23): keep the 1-point margin and stand behind orders at the same price rather
  than step one notch above the best bid to be first in line (the app pre-fills best bid + 0.5).
  Dust fix (operator 2026-11-23, "make the dust fix"): fair and the gap now ignore price levels worth
  under $1 to buy; in the 11:30 capture a sub-$1 order was a best price on 40 of 162 posted markets
  (fair moved by a median of 0.5 points, up to 20; 2 markets would have been skipped). Orders posted
  before the fix stay as posted (11-22 and the 11-23 11:30 capture).
  The fix's first live run (11-23 14:30) failed: the live API sends price and qty as text, so the
  new dollar sum raised a TypeError and no orders posted. Fixed (both read as numbers, with a test);
  the 14:30 orders (73 markets, 146 orders) were posted afterward from the saved 22:30Z book with the
  capture's own post time, so fills are judged exactly as the live run would have. Slate 11-23:
  235 markets, 7 games.
  Rebalancing replay (operator 2026-11-23, "test the rebalancing idea"; `--shifts`, both sides'
  takers in time order, line moved after each fill by the shift per full $100 size filled, sizes not
  refilled; season trade files to 2026-11-22, 6,733 markets, posted 3h before start): at a 1-point
  margin, shift 0 (static) +2.6% (SE 1.3), matched 25% of filled dollars; 0.5 point +2.8% (SE 1.2),
  matched 32%; 1 point +2.4% (1.1), 38%; 2 points +1.8% (1.0), 47%; 3 points +1.7% (0.9), 54%. At a
  2-point margin: +4.5%, +5.0%, +5.0%, +4.1%, +3.3%. Moving the line balances the book (more matched,
  smaller swings) but each move gives edge to the next taker, so return falls past about half a point
  to a point; no shift beats static by more than its SE. Output
  `artifacts/analysis/nhl/novig_paper_maker/2026-11-23/summary_novig_fair_rebalance_post3h_cancel0h.csv`.
  The daily ledger stays static (operator 2026-11-23, "Keep it static").
  Case to review with the 11-23 graded slate (operator watched it live 2026-11-23, early
  afternoon Pacific): Matt Coronato SOG 2.5 (CGY at OTT, 4:30 PM). The book was quiet for a long
  time, then a one-way burst of takers bought No (Under) at about 62.0-62.5%; a maker refilled the
  38.0% Yes bid ($36 gone within a minute), the best bid fell to 37.5% and returned to 38.0%. The
  paper Yes bid rested at 37.5% (posted 11:34). Check: the burst's times in the trade file, whether
  it lined up with news or other books' moves in the day's captures (lineup watch, Daily Faceoff,
  odds observations), whether the paper bid filled, and the result (informed flow or noise).
  Lineup at the time (Daily Faceoff, page updated 2026-11-23 17:37Z, in the 19:30Z capture): Martin
  Pospisil (F2 in the morning capture) injured, Sam Morton in at F4; Coronato unchanged at F1 and PP1.
  Reviewed 2026-11-24 (Novig's full 11-23 trade file, straights and combos; odds observations):
  there was no taker burst. The market's only takers were Over (Yes) at 40-41% (11-22 21:55 and
  23:09 PT; 11-23 04:54, 05:01, 07:21 for $121.95 payout, and 12:58 for $1.36) plus one Under
  taker at 59.5% (04:48, $57). Nothing traded between 07:21 and 12:58, and no combo leg used the
  market, so the bids the operator saw vanish around noon were makers cancelling or repricing, not
  fills. Other books held steady all day: no-vig Over about 0.39-0.42 at every capture (Pinnacle
  0.391 to 0.393; DraftKings 0.414, 0.391, 0.411, 0.442 near the close), so no news or market move
  either. Paper orders: the 37.5% Yes bid needed an Under taker above 62.5% (none after posting);
  the 60% No bid met the 12:58 Over taker at exactly 40%, behind the queue, so no fill. Result:
  Over won. Lesson: a book row disappearing is not a trade; only the trade file shows takers.
  Voids (operator 2026-11-24, "handle them"): Novig settles a scratched player's market at a
  value near the last price (Jack Roslovic 11-23, late scratch: SOG 2.5 0.371/0.629, SOG 1.5
  0.627/0.373; Anton Frondell 11-22 Points 0.50/0.50). The ledger now pays filled contracts at that
  value instead of leaving them out. Regraded: two Roslovic Under orders had filled (1,000 and 161
  contracts) for +$0.04 and -$0.00; 11-22 +$19.48, 11-23 +$81.38; season +$100.87 on $806.79.
  Open: review the ledger against the replay after about 2 weeks (about 2026-12-07); at that review,
  rerun the rebalancing replay on the added slates and revisit static vs a half-point move.
- Open: evaluation: taker share by side (season, from the backfill) and resting stack by side
  (forward, from the captures) vs the no-vig price and the result, by line (SOG 1.5, Points 0.5,
  moneyline first).
- Markout study (adverse selection), pre-registered 2026-11-25 before running (operator: "start a
  market study on the paper ledger"). Question: after our orders fill, does Novig's price move against
  us, and where? Script `backend/nhl/scripts/research_nhl_novig_markouts.py` (read-only; reuses the
  replay's `outcomes`/`taker_trades` and the shared `fill` rule; output
  `artifacts/analysis/nhl/novig_markouts_2026-11-25/`).
  - Fill events: each taker trade that fills one of our resting orders (time, our price, contracts).
    Sample L = the live ledger's orders 11-22..11-24 (exact posted orders). Sample R = the season replay,
    static, posted 3 hours before start, margin 1 point, 09-25..11-24 (fair = last taker no-vig).
  - Novig fair for our side at a time = no-vig of each side's last taker price up to that time (both
    sides needed). Markout at h = fair(fill + h) - fair(just before fill), in cents per contract on our
    side; negative = price moved against us (adverse selection). Horizons 5 min, 30 min, and close (last
    trade before start). Also: spread captured = fair before fill - our price; realized = result - price.
  - Report contract-weighted means with market-clustered SEs, traded lines first (SOG 1.5, Points 0.5),
    by side; then by time to start at fill; then (sample L only) by placement vs the best bid and by the
    input watch's role-change and unexplained-gap flags. Share of fills with no later trade in the window
    is reported (their markout is 0 by construction).
  - Reading rule: a close markout more negative than the spread captured means fills lose on average
    before the result; a side or group with markout below -1 cent (2+ SE) is an adverse-selection
    candidate to quote wider or not at all. Research only; no change to the ledger.
  - Results 2026-11-25 (cents per contract, contract-weighted; market-clustered SE in brackets).
    Added after the first run, not pre-registered: close markout excluding the filling print and
    same-millisecond prints (`close_x`), since a last-trade fair moves when our own fill prints.
    - R replay (10,943 fills, 4,466 markets, 09-29..11-21): spread captured 0.79 (0.01); markout
      5 min -0.51 (0.01), 30 min -0.56, close -0.63 (0.02), close_x -0.49 (0.02); realized +1.26
      (0.66). Most of the move comes within 5 minutes. Adverse selection takes about 60-80% of
      the spread, leaving about 0.2-0.3 cents a contract (about 0.5% of stake at 50 cents).
    - R by traded line, close / close_x / realized: Points 0.5 Over -0.59 / -0.35 / +1.7 (3.6),
      Under -0.54 / -0.43 / +1.7 (2.1); SOG 1.5 Over -0.65 / -0.49 / -0.4 (1.8), Under -0.66 /
      -0.55 / +1.8 (1.5). Other lines -0.49 to -0.93. No line or side passes the -1 cent rule.
    - L ledger (209 fills, 155 markets): spread 0.96 (0.11); close -0.75 (0.11), close_x -0.60;
      realized +6.5 (3.3), mostly luck at this size. Placement: below the best bid captures the
      most spread (1.07) and gives back the most (-0.94). Input watch "unexplained gap" fills on
      the Over: close -1.97 (0.76), 5 fills, 5 markets: the only group past -1 cent, too small to
      act on; recheck at the 12-07 review. Role-down Over fills: 5, too few.
    - Reading: no adverse-selection group to pull yet; the maker's margin after the price moves
      is thin but positive. Recheck the ledger groups (unexplained gap, placement) at 12-07.
  - Skip filter added 2026-11-25 (operator: "I'm a big fan of knowing what not to bet. Add the
    filter"), ahead of the evidence threshold above by operator choice. A tag, not a removal: orders
    are still posted and graded; `skip_reason` = `unexplained gap` (both sides, all lines of a player
    the input watch could not explain) or `role down Over` (SOG Overs, P2.44 11-24 check), read
    from the latest watch run at or before posting. `summary.csv` adds `orders_set` all / kept /
    skipped. Slates 11-22..11-24 marked from the runs that existed then: 49 of 754 orders flagged,
    15 filled, -$10.61 on $73.78 (kept: +$118.05 on $879.77); 11-25: 32 of 972 flagged. Tests in
    `backend/nhl/tests/test_novig_paper_maker.py`. Review at 12-07: skipped vs kept profit and
    markouts; whether to stop posting the skipped orders.
- Book prices vs Novig's fair when making, pre-registered 2026-11-25 before running (operator: "is it
  advantageous to view book prices when making?", then "yes, run the comparison"). Script
  `backend/nhl/scripts/research_nhl_novig_maker_vs_books.py` (read-only; reuses the markout study's
  fill events and the replay; output `artifacts/analysis/nhl/novig_maker_vs_books_2026-11-25/`).
  - Book fair at posting: the latest odds observation at or before posting, no older than 3.5 hours;
    median proportional no-vig of the books other than Novig quoting both sides of the same player,
    market and line (alternate markets folded into the main market as in P2.55; pairs above
    `two_sided_lines.HOLD_CAP` dropped; 2+ books). Also Pinnacle alone where it quotes both sides.
  - Gap = book fair minus Novig's fair at posting, for the order's side, in points. Bins: <= -2,
    -2..-1, -1..+1, +1..+2, >= +2. Negative = the books value our side below Novig (we may be
    overpaying).
  - Per bin, both samples (R replay 3 h / 1 point; L ledger): orders, fill rate, contract-weighted
    close markout and realized cents per contract (market-clustered SE). Traded lines first.
  - Forecast check on matched markets: log loss of the settled Over outcome for Novig's fair, the
    book fair and their average (x1000, lower is better, paired SE).
  - Reading rule: if fills in the <= -2 bin realize 2+ SE below the -1..+1 bin, or the book fair beats
    Novig's on log loss by 2+ SE, a book-gap rule (skip or move toward the books) is a candidate for
    the skip filter. Research only.
  - Results 2026-11-25 (gap bins on our side; cents per contract; SE in brackets). The markout
    script's sample building moved into `samples()` (same output) so both scripts share it.
    - R replay: 13,466 orders, 8,994 with a book fair (median quote age 87 min), 3,550 with Pinnacle.
      Fill rate falls as the books value our side higher: <= -2 57%, -2..-1 43%, -1..+1 37%,
      +1..+2 33%, >= +2 32%. Close markout is flat (-0.71, -0.64, -0.70, -0.45, -0.48) and realized
      shows no pattern (+4.2 (1.8), +1.2 (2.4), +1.4 (1.4), +3.5 (2.9), -2.9 (2.6)). Pinnacle alone:
      same fill pattern (54% to 24%), no realized pattern.
    - Forecast at posting (4,497 markets): Novig's fair beat the books: log loss x1000 books +1.89
      (0.64) worse, average +0.72 (0.32) worse, Pinnacle on its 1,775 markets +2.29 (0.95) worse.
    - L ledger: 754 orders, 694 with a book fair (median age 1 min). Same fill pattern (<= -2 44% vs
      -1..+1 20%); realized +2.9 (8.7) vs +7.6 (5.5); log loss books -0.56 (2.12), a tie.
    - Reading: neither trigger fired. Book prices predict which orders fill (takers hit the Novig
      side the books call generous) but not which fills lose; Novig's own price forecast as well as
      or better than the books 3 hours out. No book-gap skip rule. Book prices remain useful to
      anticipate flow; they are not a better fair for NHL props here. Caveat: the replay's book
      quotes were often over an hour old.
- Novig fee change from 2026-12-01 (checked 2026-11-25 on docs.novig.com `fees`, `maker-credit-program`,
  `maker-credits/overview`, `maker-credits/performance`; operator heard of it). Pregame straight takers
  pay 0.03 x P x (1-P) per contract (was 0; live stays 0.06): about 1.5% of stake at 50c, 1.2% at
  60c, so Novig takes from the station lose most of a 0.5-2% edge. Makers still pay no fee.
  Maker credit is live fills only, before and after 12-01 ("A pre-game fill earns no Maker
  Credit"); it drops from 25% to 10% of the taker fee, plus up to 65% monthly for enrolled makers
  with 5%+ market share or quoting uptime, which in practice needs automated API quoting. Pregame
  paper-maker economics are unchanged (no fee, no credit), so the ledger needs no change. Watch
  at the 12-07 review: fill rates after 12-01 (takers pay to hit our orders). Station check after
  12-01: Novig EV/Edge should include the new taker fee.
- Fixed 2026-11-26: the 11-25 trade file was not fetched on 11-26 (Thanksgiving, no games). The
  8rain export failed (`CURRENT_DAY_CAPTURE_PACKAGE_MISSING`), the scheduled run stopped, and the
  Novig step, last in the run, never ran; a manual collector run fetched it and graded 11-25. The
  scheduled run now still runs `08_novig_books_trial` when the daily or the export stops it
  (status unchanged; a collector failure is `novig_trial_warning`). Test:
  `test_a_no_game_day_export_failure_still_runs_the_novig_step`.
- Daily market-history lookups, 2026-11-26 (operator: "Yes, add the daily lookup"). The collector,
  with trades on, now runs `backfill_nhl_novig_history.update_history` for `BOOK_TYPES` markets
  traded on the last 7 trade days (to yesterday), skipping saved and currently open markets (about
  700 lookups after a full slate). Fixed with it: the backfill saved markets that were still OPEN when
  looked up (21 rows: 1 Points, 1 SOG, 19 mainline) and never retried them; only SETTLED markets
  are saved now and OPEN rows are dropped so they are looked up again. PLAYER_GOALS/ASSISTS stay on
  demand (`--market-types`). Tests `test_unsettled_markets_are_not_saved_and_are_retried`.

### P2.64 Daily Faceoff line combinations with power-play units (trial, 2026-11-22 to 2026-12-31)
- Operator 2026-11-22: "add daily faceoff trial". Why: Points 0.5 research (P2.58 area,
  "Actual deployment 2023-2026") found the night's power-play unit and linemates behind most of
  the gap to the market; the NHL.com article (P2.47) publishes no PP units. Daily Faceoff team
  pages list lines, pairs, goalies, PP1/PP2, PK1/PK2 and injuries with a source and update time.
  Some pages only repeat the previous game ("Last Game" source, e.g. STL 2026-11-22); others cite
  a team article (EDM 2026-11-22, whose PP units are not in that article, so they are Daily
  Faceoff's own). Daily Faceoff's contract fields link to PuckPedia (salary-cap and contract data;
  PuckPedia also sells lineup data by API, operator found 2026-11-22; not pursued during the trial).
- Done: `backend/nhl/scripts/collect_nhl_dailyfaceoff_lineups.py` (tests
  `test_collect_nhl_dailyfaceoff_lineups.py`), step `00b_dailyfaceoff_lineups_trial` of each
  scheduled run (non-blocking) and in the late lineup watch (14:30 local). Contract:
  Comprehensive Daily Capture Contract ("Daily Faceoff line-combinations trial").
- Fixed 2026-11-22 (found by the operator on the first capture): the shared name matcher let the
  last of two same-name teammates win, so VAN's Elias Pettersson (center 8480012) and Elias
  Pettersson (defenseman 8483678) were both matched to the defenseman in every NHL.com capture
  (F1 and injured rows included). Now resolved by position or left `AMBIGUOUS_NAME`; Daily Faceoff
  rows also by carried position and elimination. Saved NHL.com `lineups.csv` files keep the old IDs
  for VAN; the input watch re-matches with the current rules; research reading those files should
  re-match.
- History for the same information: actual lines and PP units per game from the official shift
  charts, 2023-2026 (`tmp/points_lines_hist/build_actual_lines.py`); pregame pages before
  2026-11-22 cannot be recovered.
- Open (evaluate at the trial end, or earlier at about 300 team-games): PP1 and line agreement with
  the actual units, by `source_kind` and update time vs puck drop, and vs the previous game's
  units; whether REPORT pages beat LAST_GAME. If Daily Faceoff adds information, a Points shadow
  with tonight's PP unit and linemates (needs a training-time equivalent: actual units from
  shift charts); if not, consider a paid source (PuckPedia) only after the operator decides.
- Points decision deferred to the month-end review (operator 2026-11-25: "let's wait for the end
  date then decide"). Recent read (11-16..11-24, production Points, 992 Points 0.5 player-lines,
  scratch `tmp/points_recent.py`): favored-side win rate model 59.2% vs market 58.6% (parity), log
  loss model worse by 6.7 x1000 (SE 3.7), worse on the large slates; disagreements won 52.3% (130);
  level low on Overs (model 45.0, market 47.5, hit 49.3; at 1.5: 14.5 / 18.9 / 17.3). Options to put
  to the operator then: (1) the untested Points starting-lineup card (starting PP1 and linemates
  from `artifacts/analysis/nhl/sog_deployment_input_2026-11-24/starting_lines_2023_2026.pkl` for
  training, Daily Faceoff tonight), built like `SOG_CARD_TOT`; (2) keep Points as an agreement check
  only; (3) a market blend as for MLB strikeouts (a calibration layer: operator approval needed).
- Pre-registered 2026-11-26 (operator: "was the blend calibration ever tested on points?", then
  "Yes, run it"): held-out Points market blend. Research only; no calibration layer is applied.
  Blend: logit(p) = w x logit(model) + (1 - w) x logit(market no-vig). Weight fixed from 2025 alone
  before scoring 2026: best log loss on the 2025 BetOnline two-sided Points 0.5 replay (10,353
  lines, grid step 0.005) is w = 0.005 (essentially the market). Secondary weights, also fixed:
  w = 0.25 (the station-filter weight from 11-22) and w = 0.5. Scored on 2026-11-16..11-25 production
  Points player-lines with a two-sided market at the 1 pm capture (`HOLD_CAP`, as
  `tmp/points_recent.py`), Points 0.5 first, then 1.5; Over outcome. Reports: log loss x1000 for
  model, market and each blend, paired SE vs the model and vs the market; favored-side win rate;
  by slate size (10+ games vs fewer). Reading fixed in advance: the blend "improves predictions" if
  it beats the model by more than 2 SE; it "adds to the market" only if it also beats the market
  by more than 2 SE (expected not, at w = 0.005). Caveat: 2025 market was BetOnline alone, 2026 is
  the median of books.
- Result 2026-11-26 (`tmp/points_blend_heldout.py`, output `tmp/points_blend_heldout.txt`; 9 slates,
  11-20 no slate). Log loss x1000, minus the model (SE); negative = better than the model:
  - Points 0.5 (1,267): market -5.7 (3.3); w 0.005 -5.8 (3.3), 1.8 SE, **misses the 2 SE rule**;
    w 0.25 -5.7 (2.5) and w 0.5 -4.7 (1.7) pass it. No blend beats the market (within 1.1). 10+ game
    slates (962): market and w 0.005 -8.7 (3.8), w 0.25 -7.9 (2.9). Under 10 games (305): the model
    is better than the market by 3.6 (6.9), not significant. Favored-side win rate is flat (58.3-59.7).
  - Points 1.5 (1,141): w 0.005 -2.8 (4.7), w 0.25 -4.7 (3.6), w 0.5 -4.7 (2.4): none passes. Large
    slates the market is better by 10.3 (5.7); small slates the model is better than the market by
    21.2 (7.9), so the market overstates 1.5 Overs there (20.1 vs 12.4 hit).
  - Reading: held out, the market (and the 2025-weight blend, which equals it) forecasts Points 0.5
    better than the model, about 2 SE, driven by the large slates; a partial blend (0.25-0.5) keeps
    most of that gain and is the only weight that passes. No blend adds to the market. The model's
    remaining value is on small slates and at 1.5, where it beats the market. Not applied.
- Pre-registered 2026-11-26 (operator: "why would slate size make a difference? isn't it simply
  scale? ... can't you test on this season's small slates?"): Points model vs market by slate size,
  whole season. Primary: production `8cda6061` slates 11-01..11-25; retired models 10-10..10-31
  reported apart. Same rows as above (1 pm two-sided market, `HOLD_CAP`; scratch
  `tmp/points_season_rows.py`, `tmp/points_slate_size.py`). Slate size bins: 1-4, 5-9, 10+ games.
  Per bin and line (0.5 first, then 1.5): log loss model minus market x1000 with SE clustered by
  slate (lines in one slate share games and news), favored-side win rate, mean P(Over) vs hit.
  Then whether it is size or what comes with it: per-slate log-loss gap against game count
  (slope, slate-weighted), and the gap by model-market disagreement size within each bin. Reading
  fixed in advance: slate size matters only if the 10+ bin and the 1-4 bin differ by more than 2
  clustered SE; otherwise the 11-16..11-25 split is treated as chance.
- Result 2026-11-26 (output `tmp/points_slate_size.txt`). Log loss model minus market x1000,
  positive = market better, SE clustered by slate:
  - `8cda6061` Points 0.5 (24 slates, 3,072 lines): 1-4 games +0.7 (6.1), 5-9 +4.5 (4.5), 10+ +9.5
    (2.2), all +7.0 (2.0). 10+ minus 1-4 = +8.8 (6.4), **1.4 SE: fails the rule**; per-slate slope
    +0.24 per game (SE 0.72). Points 1.5: +1.0 / -6.4 / +7.1, all +3.1 (3.9); 10+ minus 1-4 0.5 SE.
  - Retired models (22 slates): far worse everywhere (0.5 all +29.6 (8.5)), no size pattern (0.2 SE).
  - Reading: slate size is not a demonstrated cause; the 11-16..11-25 split was chance. Over the
    season `8cda6061` trails the market on Points 0.5 by about 7 (3.5 SE). The loss sits in the big
    disagreements: 10+ slates, model 6+ points below market (482 lines) +26.9 (8.0), model Over 41.2
    vs market 46.9 vs hit 50.8; gaps under 3 points tie everywhere. Level: model 45.8 vs market 47.8
    vs hit 48.2 (Overs understated). Favored-side win rate ties (59.3 vs 59.5). An unweighted
    slate-level slope replaced a first per-line-weighted slope whose SE was wrong (0.05).
  - Correction 2026-11-26: 11-01..11-25 is three production identities of one recipe, not one:
    `8cda6061` 11-01..11-14, its PP-TOI refit `c940ae2f` 11-15..11-16 (P2.53) and the Utah-restored
    refit `2f0824cf` from 11-17 (P2.57). The numbers above pool them; later studies report them apart.
- Pre-registered 2026-11-26 (operator: "check the data for roi on largest slate days vs.
  medium/small slate for station wagers and tell me if my feeling of small slates do better than
  large slates is correct"): station NHL ROI by slate size. Bets: station history file to 11-16
  plus saved dailies to 11-25, deduped by Wager ID, graded W/L/P, `$ W/L` over `Amount`. Slate size
  = NHL games that date (odds observations, distinct moneyline events). Bins 1-4, 5-9, 10+. ROI per
  bin with SE clustered by slate (per-slate profit and stake), all bets, then Points and SOG, then
  before and after 11-01. Reading fixed: "small slates do better" holds if ROI 1-4 minus ROI 10+
  exceeds 2 clustered SE; the direction is reported either way.
- Result 2026-11-26 (`tmp/station_roi_by_slate.py`, output `tmp/station_roi_by_slate.txt`; 1,301
  bets, 51 slates; game counts from odds observations, Novig events before 10-14, 41 of 42 overlap
  days equal). **Holds: 1-4 games +6.9% (SE 5.6, 304 bets), 5-9 +5.7% (4.6), 10+ -8.5% (2.2, 731
  bets); 1-4 minus 10+ = +15.4 pts, 2.5 SE.** Points 10+ -13.3% (2.0 SE vs 1-4); SOG 10+ -2.4%
  (1.6 SE). Before 11-01 2.3 SE; from 11-01 10+ -11.9% but 1-4 -1.9%, 0.9 SE. Same prices and
  station EV on every size (price 56.7-58.6%, CLV fair delta 0.04-0.25); the win rate falls
  (1-4 60.3%, 5-9 62.0%, 10+ 52.9%) and big slates carry 36.5 bets per slate vs 16. So the loss is
  forecast quality on big slates, not price or bet EV; it lines up with the Points model's worse
  log loss on 10+ slates in its big disagreements (above). Cause not yet tested.
- Rerun 2026-12-11 (operator: "13 game slate tomorrow ... end up get kicked in the teeth", then "dig in"), 10-10..12-10,
  slate size = games with production predictions, bins 1-7 / 8-11 / 12+ (34 / 12 / 14 slates). Station SOG+Points
  (saved dailies, per day): 1-7 +8.2% (424 bets, 13.7 a slate), 8-11 -13.6% (304, 30.4), 12+ -5.7% (422, 30.1); small beat big
  in Oct, Nov and Dec; big slates were taken at higher station EV (median 14.2% vs 9.9%). Production Points 0.5 picks, EV 0%+,
  all books: +3.3% / -2.5% / -3.0%; SOG 1.5 picks no worse on big slates. The Points loss is the Under: picks predicted 66.7% on
  12+ and won 58.2% (1-7: 66.5% vs 62.7%); Overs on target. Every Points 0.5 player: actual minus model P(1+) +0.5 / +2.5 /
  +2.2 pts. Market lines, log loss model minus market x1000 (slate-clustered SE): +11.2 (4.2) / +11.7 (3.0) / +18.4 (6.9);
  12+ minus 1-7 = 0.9 SE, so slate size is still **not a demonstrated cause**. The loss stays where it was on 11-26: lines with
  the model 6+ pts below market hit 47.6% / 51.5% / 50.5% against model 37-38% / 36% (market 48%); ties within 3 pts everywhere.
  Big slates carry more of those lines and the station plays twice the bets there. Side checks: early (before 6 pm ET) games
  understated in every bin (+3.6 to +4.7 pts); small slates have more back-to-back games (33% of players vs 12-19%). No rule
  proposed; the fix is the model's big Under calls (P2.122 shadows are the model-side candidate). Scratch
  `tmp/roi/slate_size_record.py`, `tmp/roi/slate_size_points{,2,3,4}.py`.
- Pre-registered 2026-11-26 (operator: "yes, run the goals-vs-assists split against Novig's
  prices"): which half of the Points model is low. Model: each slate's production artifact by
  identity (`8cda6061` 11-01..11-14, `c940ae2f` 11-15..11-16, `2f0824cf` 11-17..11-25; reported apart
  and pooled), applied to
  the latest Points capture features at or before 18:00Z (1 pm ET) to give goal and assist means
  (checked: their sum must reproduce the capture's expected points). P(goal) = 1 - exp(-mu_g),
  P(assist) = 1 - exp(-mu_a). Market: Novig PLAYER_GOALS 0.5 and ASSISTS 0.5, fair = no-vig of each
  side's last taker price before puck drop (as the markout study's fair); players and results from
  Novig market history (backfill `--market-types PLAYER_GOALS,ASSISTS`, trade days 11-01..11-25, about
  9,500 lookups at 4/s). Rows: the Points 0.5 two-sided lines of the slate-size study. Report, by the
  Points gap bins (model 6+ below market, 3-6 below, within 3, above 3): mean model minus market in
  expected counts (mu = -ln(1 - p)) for goals and for assists, and log loss x1000 model minus market
  for each against the settled result. Reading fixed: in the 6+ below bin, the half with the larger
  count gap that also loses to the market on log loss (2+ SE, clustered by slate) is "the half that
  is low"; both if both qualify; neither if neither.
- Pre-registered 2026-11-26 (operator: "Why do large slates hurt the model's forecast?"): what comes
  with large slates. Rows: Points 0.5 two-sided lines 11-02..11-25 (goals+assists recipe; identities
  reported apart where n allows). d = log loss model minus market x1000, SE clustered by slate; size
  bins 1-4, 5-9, 10+. Candidates (prior work: opponent and goalie inputs added noise, 11-01; game
  total + PP unit near market parity, P2.58 shadow running since 11-16; rest days never a Points input):
  (1) Selection: |model - market| distribution by size; d by size within gap bins. (2) Rest: team
  days since its previous game (`prior_team_game_contributions.csv`), back-to-back share by size, d
  for back-to-back vs rested. (3) Game environment: team implied goals and game total from the P2.58
  shadow inputs (slates it ran); d by implied-goals third; the shadow `TOTALS_PPU_3S` vs market by
  size. (4) Timing: hours from 18:00Z to puck drop; d for under 4 h vs later. (5) Which side moves:
  absolute log loss of model and of market by size. Reading fixed: a factor is a candidate cause
  only if its share differs by size, d differs across its levels by 2+ clustered SE, and the 10+
  minus 1-4 gap in d shrinks when compared within its levels; otherwise not shown.
- Result 2026-11-26 (`tmp/points_large_slate_causes.py`, output `tmp/points_large_slate_causes.txt`;
  2,987 rows, 23 slates). **None of the five qualifies.** (5) Both get worse on big slates: log loss
  model 635.9 / 661.5 / 675.7, market 635.3 / 658.9 / 666.2 (1-4 / 5-9 / 10+); the model loses 9
  more. (1) Big slates do not carry more extreme gaps (6+ below: 24.7% / 22.1% / 19.9%); the size gap
  sits in the 6+ below bin (10+ +30.3 vs 1-4 -10.7, 1.8 SE). (2) Back-to-backs are rarest on big
  slates (9.9% / 26.0% / 4.2%). (3) Implied goals equal by size (3.14 / 3.17 / 3.12); the totals +
  PP unit shadow is also worse than the market on 10+ slates (+8.0, SE 1.4). (4) No 1-4 slate
  starts under 4 h after 18:00Z; timing not shown.
- Follow-up 2026-11-26 (added after the first run, not pre-registered): slate scoring surprise
  (Over hit minus market mean P, per slate). Per-slate d tracks it: slope +1.92 per point (SE
  0.26), correlation +0.85; with surprise in the fit, the 10+ effect is +0.23 (SE 3.56), gone. The
  model sits 2-4 points below the market on P(Over) every slate, so it wins on low-scoring nights
  and loses on high-scoring ones. Over the season (10-10..11-25) 10+ slates ran +1.40 (SE 0.91)
  vs 1-4 -0.24 (1.85): hotter but not shown to be systematic. Reading: the model's big-slate loss is
  its constant Under lean meeting slightly hot big-slate nights, with less nightly noise on big
  slates (SD 3.95 vs 8.09) so the loss shows consistently. Station bets do not fit fully: on 10+
  slates Points Unders -13.9% (229) fit the scoring story, but Points Overs -10.3% (101) and SOG
  Overs -9.6% (191) also lose, so the station's big-slate loss is not explained (`tmp/points_large_slate_followup.txt`).
- Result 2026-11-26, goals vs assists (`tmp/points_goals_assists_split.py`, output
  `tmp/points_goals_assists_split.txt`; 9,509 Novig PLAYER_GOALS/ASSISTS markets looked up, 0 failed).
  22 slates (11-01 skipped: its morning capture was the pre-switch `fb701c67`; 11-20 no slate); the
  goal and assist means sum to the capture's expected points exactly; 97.2% of rows match the
  graded model_p. Novig prices on 1,582 of 2,987 Points 0.5 rows for goals and 1,056 for assists.
  - 6+ below bin, pooled: goals model 20.4% vs market 26.0% vs hit 26.7%, count gap -0.074, log
    loss +21.2 (SE 9.3, 2.3 SE); assists 30.4% vs 39.4% vs 39.5%, count gap -0.143 (twice goals),
    +24.1 (SE 16.4, 1.5 SE). By the fixed rule goals qualifies; assists has the larger gap but
    misses 2 SE (fewer assists markets).
  - All rows: goals model 25.3% vs market 26.9% vs hit 26.2% (mean 0.298 vs 0.320), +3.4 (SE 2.4);
    assists 36.7% vs 39.4% vs 40.1% (0.472 vs 0.517), +10.2 (SE 5.5). The assists model runs about
    9% low and the market has the assist level right; goals run about 7% low against a market a
    little high. Same direction in `8cda6061` and `2f0824cf`.
  - Reading: both halves are low; assists carries the larger share of the Under lean (about two
    thirds of the count gap) and the market prices assists at the observed rate. Next questions:
    whether league assists per goal rose from the 2023-24 training season, and assists' dependence
    on linemates and PP unit (the untested lineup card).
- Pre-registered 2026-11-26 (operator: "Yes, check it"): league assists per goal by season. Per
  skater-game goals, assists and assists per goal, regular season: full seasons 2022-23..2025-26 from
  the production contract's `league_rates.csv`; same-window comparison (first regular-season game
  to 11-25) for 2023-24..2025-26 from the restored official outcome frame and for 2026-27 from the
  nightly reconciliations' `canonical_skater_outcomes.csv` (latest per date). Training season for
  the assists model is 2023-24. Reading fixed: a rise in assists per goal or assists per
  skater-game of 5%+ over 2023-24 in the same window would account for a material part of the
  model's ~9% assist shortfall; under 3% would not.
- Result 2026-11-26 (`tmp/league_assists_per_goal.py`, output `tmp/league_assists_per_goal.txt`;
  2023-24 and 2024-25 from the model's training frame, which matches the contract league rates;
  2025-26 restored frame; 2026-27 reconciliations, regular season 09-29..11-25, 14,364 skater-games).
  Full seasons, assists per goal: 1.684 / 1.668 / 1.684 / 1.689 (2022-23..2025-26): flat. Same
  window to 11-25: assists per skater-game 0.2875 / 0.2850 / 0.2863 / **0.2964**, goals 0.1762 /
  0.1696 / 0.1686 / **0.1750**, assists per goal 1.631 / 1.681 / 1.698 / 1.694. 2026-27 vs 2023-24
  (pre-registered base): assists per skater-game +3.1%, assists per goal +3.9%; vs the training
  average (2023-24 + 2024-25 full seasons, 0.2839) assists per skater-game +4.4%, goals +3.3%.
  Reading: between the fixed thresholds (3-5%). Scoring this season is up about 3-4% on both halves
  over what the model trained on, with assists per goal about flat; that accounts for roughly a
  third to half of the assist shortfall (~9%) and about half of the goal shortfall (~7%). The rest
  is not league level. Earlier (11-01) a league-level pass-through on the 2025 holdout was worse,
  when 2025 ran close to training; 2026 runs higher.
- Pre-registered 2026-11-26 (operator: "is it possible to use novig history and build orders then
  grade them? I would find it interesting if we could see outcomes on these large slate days"):
  the P2.65 season replay (`research_nhl_novig_markouts.samples()` sample R: every settled
  Points/SOG/Saves market in the lanes, orders 3 h before start at Novig's fair minus 1 point, filled
  by later takers, graded on Novig's settlement), rerun to include 11-25, split by slate size. Slate
  = ET date of puck drop; games = Novig NHL events that date. Bins 1-4, 5-9, 10+. Per bin: fills,
  stake, profit, ROI, and per contract (cents) spread captured, close markout and realized, with SE
  clustered by slate; Points and SOG apart. Reading fixed: large slates are worse for the maker if
  10+ minus 1-4 realized is below -2 clustered SE; the close markout (less noisy than results) says
  whether any difference is adverse selection (prices move against fills) or outcomes.
- Result 2026-11-26 (`tmp/novig_replay_by_slate.py`, output `tmp/novig_replay_by_slate.txt`; replay
  rerun after the 11-21..11-25 market-history lookups: 11,597 fills, 57 slates 09-29..11-25). **No
  large-slate penalty for the maker.** ROI 1-4 games +3.7% ($46.0k staked), 5-9 +2.4%, 10+ +1.9%
  ($108.4k); realized per contract +1.82 / +1.17 / +0.95 cents, 10+ minus 1-4 -0.86 (SE 1.39, -0.6
  SE); close markout -0.69 / -0.62 / -0.62, the same on every size. Points and SOG alike (-0.6 SE);
  Saves prices move less against fills on big slates (+2.4 SE). By slate: 11-21 (14 games) +$369,
  11-22 +$44, 11-23 +$449, 11-24 +$145, **11-25 (14 games) -$554 on $4,277** (realized -6.49 cents,
  markout -0.78, normal). 11-25 was outcomes, not price moves: the sides takers bought won (Points
  Under fills won 17% at a 51% price, 23 fills; SOG Unders 43% at 53%, 97). The replay and the live
  ledger (-$105 on $1,073) lost on the same night. Reading: the station and Points-model big-slate
  pattern (forecasting) does not carry to the maker, whose results track Novig's own prices.
- Pre-registered 2026-11-26 (operator: "yes, pre-register and run the timing test on the replay"):
  when adverse selection happens. Replay as above (Novig fair minus 1 point, $100 payout per order,
  filled by later takers, settled by Novig) posted 6 h before start (3 h baseline also reported).
  Fills by time to puck drop: 6-4 h, 4-3 h, 3-2 h, 2-1 h, 60-30 min, 30-10 min, under 10 min. Per
  window: fills, spread captured, close markout, realized and profit per contract (cents), SE
  clustered by slate; Points and SOG apart. Cancel policies: keep only fills before 2 h, 1 h, 30
  min, 10 min or puck drop: fills, profit, profit per contract. Secondary (operator: "do you think
  that is where it comes from?"): close markout and realized by taker trade size (quartiles of the
  taker's qty). Reading fixed: realized is primary (close markout shrinks mechanically near puck
  drop, less time to move). Cancelling at T helps only if fills after T realize below zero by 2+
  clustered SE; a window or taker size is "informed" if its realized is below the 3-6 h fills by 2+
  clustered SE.
- Result 2026-11-26 (`tmp/novig_replay_timing.py`, output `tmp/novig_replay_timing.txt`; 57 slates).
  Posted 6 h: 12,343 fills, +$4,269 on $195k (+1.07 c/contract); posted 3 h: 11,597, +$4,640 on
  $190k (+1.20 c). **No informed window and no cancel time that helps.** By time to puck drop (6 h
  post) realized 4-6 h +1.72, 3-4 h -0.33, 2-3 h +2.43, 1-2 h -0.38, 30-60 min +2.16, 10-30 min
  -1.57, under 10 min +1.62 cents; none below the 3-6 h fills by 2 SE (worst 10-30 min -1.2 SE;
  SOG 10-30 min -1.7 SE). Close markout flat at -0.5 to -0.8 in every window; spread captured falls
  from 0.84 to 0.62-0.70 inside 3 h. Cancelling at 2 h / 1 h / 30 / 10 min drops fills that
  realized +0.21 / +0.59 / -0.30 / +1.62 cents (all within 0.5 SE): every cut loses money or ties.
  Taker size (quartiles of taker qty: up to 8, 8-20, 20-61, 61+ dollars payout): close markout
  -0.42 / -0.48 / -0.59 / -0.69 (prices move most after the largest takers) but realized -0.01 /
  -0.43 / +1.01 / +1.42 cents: the large takers move the price yet lose to us on results; the
  small takers neither move it nor pay us. Reading: the 60-80% "adverse selection" is price
  movement after fills, largest after big trades (part of it is the fill's own print, as close_x
  showed); it does not show up as losing outcomes in any window or taker size. Timing offers no
  lever for the pregame maker; quoting a full 6 h and through puck drop is no worse than 3 h.
- Pre-registered 2026-11-26 (operator: "Yes, pre-register and run 1 and 2"): two offensive moves on
  the 3 h season replay (fair minus 1 point, $100 payout per order, filled by later crossing takers,
  settled by Novig; the replay assumes our order is first in line at its price).
  (1) Refill after a large taker: when a taker of $61+ payout (the top quarter in the timing test)
  fills the order, top it back up to $100 at the same price, at most 5 times per order; control:
  top up after any fill. Report the added fills apart from the base fills: fills, contracts,
  profit, realized and close markout per contract (cents), SE clustered by slate. Reading: refilling
  helps if the added fills realize above zero by 2+ clustered SE (and the large-taker trigger beats
  the any-fill control).
  (2) Lock both sides: (a) how often the base replay already holds both sides of a market (matched
  contracts = min of Over and Under contracts filled) and what matched and unmatched contracts earn;
  (b) after each base fill at price p, a hedge order on the other outcome at 1 - p - L for the
  filled amount, L = 1, 0.5 and 0 cents locked, filled by later takers of the fill's side crossing it
  before puck drop. Report hedge fill rate, locked profit, and the change in profit and in the
  slate-to-slate SD of profit against leaving those contracts unhedged. Caveat: hedge fills can use
  taker flow the base order on that outcome also used. Reading: hedging is worth it if it keeps
  total profit within 1 SE while cutting the slate SD, or raises profit by 2+ SE.
  (3) Related-market repricing is the next study after these.
- Results 2026-11-26 (`tmp/novig_replay_refill.py`, `tmp/novig_replay_lock.py`; outputs `.txt` beside
  them). Base 3 h replay: 11,597 fills, 385,448 contracts, +$4,640, slate SD $330.
  - (1) Refill. Measured as variant total minus the base replay per slate (the first by-leg split
    counted the original order's unused size as added; superseded). Large-taker trigger: +288k
    contracts, **+$5,252 (SE 4,166, 1.3 SE: fails the 2 SE rule)**, +1.82 c per added contract,
    slate SD 330 -> 778. Any-fill control: +$5,216 (1.3 SE), so the large-taker trigger adds nothing.
    By lane: Points +$2,972 (2.3 SE, +10.0 c per added contract; control +$3,064, 2.0 SE), SOG
    +$3,930 (1.1 SE), Saves -$1,651 (-1.1 SE). Refills sit at about Novig's fair (spread captured
    0.02 c) and profit only through outcomes. Caveat: the replay puts our refilled order first in
    line at its price. Reading: not shown overall; Points refills are the one positive signal, a
    secondary split.
  - (2) Lock. (a) The base replay already holds both sides in 1,050 of 4,792 filled markets: 12.4%
    of contracts matched at a 2.00 c lock, +$955 riskless of the $4,640. (b) Hedging each fill on the
    other outcome: lock 1 c hedges 27.6% of contracts, profit -$635 (SE 932, -0.7 SE), slate SD 330 ->
    309; lock 0.5 c 32.5%, -$726 (-0.7 SE), SD 296; lock 0 c 37.1%, -$2,056 (-1.8 SE), SD 287. Reading:
    the 1 c hedge meets the fixed rule (profit within 1 SE, SD lower) but cuts swings only 6% for
    about 14% of profit: our fills earn about +1.2 c directionally, so hedging below that gives up
    edge. Not worth it at this size; keep the natural two-sided matches.
- Open lead (operator 2026-11-26: "this should not be overlooked ... interesting that it's points"):
  Points refills earned +10.0 c per added contract (+$2,972, 2.3 SE), a secondary split. Carry to
  the 12-07 review with the forward slates.
- Pre-registered 2026-11-26 (operator: "yes, Pre-register and run the related-market repricing
  study"): does a taker trade in one of a player's Novig markets predict the next move in his other
  markets? Markets: POINTS and SHOTS_ON_GOAL (all lines), PLAYER_GOALS and ASSISTS 0.5, games
  11-01..11-25 (the span with goals and assists mapped); player = name and event. Trigger: a taker
  trade of $61+ payout on market A before puck drop; direction +1 if the taker bought Over, -1 Under.
  For each other market B of the same player and game with a Novig fair before the trigger (no-vig of
  each side's last taker price, the markout study's fair): signed move of B's P(Over) in cents, x
  direction, at +5 min, +30 min and puck drop; the same B's signed move in the 30 min before the
  trigger as a control; and B's signed result (settled Over minus fair before the trigger, x
  direction). Pairs grouped A type -> B type (same type other line; Points <-> goals, assists; SOG
  <-> Points, goals; goals <-> assists). SE clustered by game. Reading fixed: repricing B has a basis
  if its signed 30-min move beats the pre-trigger control by 2+ SE and is at least 0.5 c (most of the
  0.8 c spread); it pays only if B's signed result is also above zero by 2+ SE.
- Pre-registered with it, Points refill follow-up (secondary, from the refill test's large-taker
  run): Points added profit per slate split by period (09-29..10-27 vs 10-28..11-25), line (0.5 vs
  1.5+), and the side refilled; reported, not a decision rule.
- Result 2026-11-26, related markets (`tmp/novig_related_markets.py`, output `.txt`): 14,984 settled
  markets, 267,144 taker trades, 65,010 large pregame triggers, 64,707 trigger/related-market pairs in
  173 games. **No basis.** Signed move of the related market: +0.01 c at 5 min and at 30 min, +0.09 c
  by puck drop; 30 min minus the pre-trigger control -0.00 (-0.4 SE); result +0.09 c (SE 0.62). No
  pair passes: largest 30-min moves assists -> SOG +0.08 over control (1.4 SE) and Points -> SOG
  +0.04, all far under 0.5 c; results all within 2 SE (Points -> assists -3.71, -1.8 SE). Reading: on
  Novig a large trade in one of a player's markets does not lead his other markets; repricing them
  after a fill has nothing to capture.
- Result 2026-11-26, Points refill splits (`tmp/points_refill_splits.py`, output `.txt`): the replay's
  Points lane is 0.5 only. Gain by period: 09-29..10-27 -$21 (0.0 SE), 10-28..11-25 +$2,994 (3.2 SE,
  +18.8 c per added contract). By side refilled: Under +$2,707 (2.2 SE; 88% of added fills), Over
  +$265 (0.6 SE). Reading: the lead is recent and one-sided (refilling the Under after takers bought
  Points 0.5 Overs in size); it did not hold in October. Watch forward at the 12-07 review.
- Pre-registered 2026-11-26 (operator: "Yes, pre-register and run the goals and assists replay"):
  should the paper maker quote anytime goals and assists? The season replay unchanged (3 h before
  puck drop, Novig fair minus 1 point, $100 payout per order, filled by later crossing takers,
  settled by Novig) with PLAYER_GOALS 0.5 and ASSISTS 0.5 added to its lanes. Window: games
  11-01..11-25 (the span with goals and assists mapped); SOG 1.5/2.5, Points 0.5 and Saves over the
  same window as the comparison. Per lane: markets with a fair at posting, orders, fill rate,
  fills, stake, profit, ROI, and per contract spread captured, close markout and realized (cents),
  SE clustered by slate; profit per slate. Reading fixed: a lane is worth adding if its realized
  per contract is above zero by 2+ clustered SE; it is "as good as SOG" if within 1 SE of SOG's
  per-contract realized or better.
- Result 2026-11-26 (`tmp/novig_replay_goals_assists.py`, output `.txt`; 24 slates 11-01..11-25).
  Per lane: markets, fill rate, stake, profit, profit per slate, realized c/contract (SE):
  goals 0.5 1,456, 27.2%, $30.7k, +$1,246, $51.9, +2.26 (1.57); assists 0.5 740, 27.2%, $10.8k, +$145,
  $6.0, +0.66 (2.82); SOG 1.5 1,484, 38.9%, $38.8k, +$1,095, $45.6, +1.37 (1.30); SOG 2.5 +$340, +0.73
  (1.31); Points 0.5 +$1,447, +4.15 (2.48); Saves +$488, +3.06 (3.09). Spread captured and close
  markout for goals (0.75 / -0.56) and assists (0.76 / -0.58) match SOG and Points. Goals minus SOG
  realized +1.12 (0.6 SE); assists minus SOG -0.47 (-0.2 SE). Reading: no lane, SOG included, clears
  2 SE in 24 slates; goals is as good as SOG by the fixed rule and about the same size per slate
  ($52 vs $46), a second lane of SOG's scale. Assists is as good per contract but small ($6 per
  slate), with the Under side losing (-$580) and the Over side winning (+$725). Goals sides: Overs
  +$702 on $5.3k, Unders +$544 on $25.3k.
- Done 2026-11-26 (operator: "Add anytime goals to the live paper ledger"): PLAYER_GOALS 0.5 is a
  paper-maker lane from slate 2026-11-27 (`novig_paper_maker.LANES`); the collector fetches goals
  books at 0.5 only (`BOOK_STRIKES`) and its daily history lookups now include PLAYER_GOALS (all
  lines traded, about 275 markets a day). The skip filter's unexplained-gap rule covers goals (all
  lanes); the role-down rule stays SOG only. Watch at the 12-07 review: goals fills, profit and
  markouts against SOG; the Novig step's run time with about 400 more books on a full slate.
  Test `test_anytime_goals_is_a_lane_at_half_a_goal_only`.
- Kalshi goals and assists data, checked 2026-11-26 (operator: "Confirm Kalshi's API serves NHL goal
  scorer history"; public API, no key; scratch `tmp/kalshi_probe*.py`). Series `KXNHLGOAL` (goals) and
  `KXNHLAST` (assists), also `KXNHLPTS` and `KXNHLSAVES`. Current endpoint `/markets`: settled markets
  this season from 10-04 (assists) / 10-07 (goals), lines 1+, 2+, 3+ (ticker suffix -1/-2/-3).
  Historical endpoint `/historical/markets` (cutoff 2026-09-27; it ignores the close-time filters, so
  page by cursor): goals 2025-11-22..2026-06-15 (37,973 markets, 989 games; before about February
  one "Anytime Goalscorer" market per player, no suffix), assists 2025-11-25..2026-06-15 (29,869).
  Trades with time, price and taker side from `/markets/trades` (current) and `/historical/trades`
  (older). Thin: a typical anytime-goal market traded $5-$450 in total (busiest seen $12,787), and
  trades run into the game, so pregame prices must be filtered. Not used yet; a Kalshi vs Novig goals
  comparison would wait until the goals paper lane has a forward record.
- 2026-11-24 status (operator asked whether it works as intended): every capture 11-22..11-24
  ran (all teams fetched, PP units on every team, 0-3 unmatched names per capture: Sam Morton
  call-up, matched by 14:30; Steven Lorentz once; "Dylan Larkin" listed under MTL never matched).
  Watch at evaluation: `source_kind` shifts during the day (11-23: 13 of 14 REPORT at 05:45, 9 of
  14 LAST_GAME at 08:30). 26 team-games so far. SOG now also depends on this: tonight's PP1,
  line and linemates close most of the SOG model's gap to the market (P2.44, deployment test);
  the evaluation should score SOG with the projected units as well as Points.
- First accuracy check, 2026-11-24 (operator: "Yes, measure accuracy"; 11-22..11-23, 12 games,
  22-24 team-games). `backend/nhl/scripts/research_nhl_dailyfaceoff_accuracy.py --start --end`
  (read-only; output `artifacts/analysis/nhl/dailyfaceoff_accuracy/`). Actual units from
  `nhl.shiftcharts_shifts` with the training-history rules (matches
  `tmp/points_lines_hist/build_actual_lines.py` on every 11-21 player-game). Last capture before
  puck drop; share of actual PP1 players projected on PP1, skaters on the right unit, actual F1
  projected on F1, actual linemates projected together, projected skaters who dressed:
  - Daily Faceoff: PP1 92.7%, unit 51.8%, F1 57.6%, linemates 73.6%, dressed 97.2% (22).
  - NHL.com: no PP; unit 51.2%, F1 61.1%, linemates 74.4%, dressed 97.2% (24).
  - Previous game's actual units: PP1 89.2%, unit 44.7%, F1 50.0%, linemates 63.0%, 93.1% (24).
  - By capture: PP1 86% at 05:45 and 08:30, 93% at 11:30, 92% at 14:30; linemates 63% to 78%
    at 11:30. Team reports (13) PP1 95%, linemates 82%; "Last Game" copies (4) PP1 85%.
  - Reading: Daily Faceoff's PP units are new information (NHL.com has none) but only a few points
    better than repeating the previous game's PP1; lines are no better than NHL.com's. Unit
    numbering is strict (actual lines ranked by tonight's 5v5 TOI), so linemates is the fairer
    line measure. Two slates are too few; rerun at the evaluation. Open: which part of the
    deployment card carries the SOG gain (PP1, line or linemates) decides which accuracy matters;
    the card's gain may include in-game changes (tonight's PP rank and TOI rank).
- Case to check 2026-11-25 (operator compared PuckPedia's VGK page, 2026-11-24 about 10:35 PT,
  VGK vs EDM): even-strength lines, pairs and starting goalie (Hill) identical to Daily Faceoff's
  (a "Last Game" copy, updated 11-23 15:08Z). PP1 differs: Daily Faceoff Eichel, Stone, Marner,
  Hertl, Olofsson (the actual PP1 in VGK's last two games, 11-19 and 11-21, by shift charts);
  PuckPedia Hertl, Eichel, Stone, Connelly, Theodore, with Marner on neither unit. Tonight's
  shift chart settles which was right (`research_nhl_dailyfaceoff_accuracy.py`; PuckPedia is not
  captured).
- Against the starting lineup (2026-11-24, `--against starting`, same 22-24 team-games): Daily
  Faceoff PP1 96.4%, unit 50.8%, F1 66.7%, linemates 77.0%; NHL.com unit 50.2%, F1 56.9%,
  linemates 77.5%; previous game's starting units PP1 92.5%, F1 44.4%, linemates 65.5%. Team
  reports (13): PP1 96.9%, linemates 85.1%.

### P2.63 Same-team stacked plays and opponent defence (review at month end, 2026-11-20)

- Status: **CLOSED 2026-12-06 — no stacking rule (operator: "no stacking rule. close this item.").** The check
  below found stacks do not lose ROI. Was: DEFERRED to the 11-28/11-30 reviews; no rule or model change. Operator
  (2026-11-20): place every wager the filters pass through the end of the month,
  then decide what to lean into or avoid.
- Evidence: 2026-11-19 VAN at SEA, five Seattle unders (Wood, Samoskevich,
  Dunn, Gaudreau Points Under 0.5; Beniers SOG Under 1.5) went 0-5, -$51, in a
  5-1 Seattle win against the league's worst defence; the rest of the NHL
  slate was 20-15-1, +$0.27. Plays on one team in one game are one bet on the
  game script, not independent.
- Already tested: opponent defence and goalie for Points (P2.39, noise
  level), opponent goals-against proxy (P2.58 +GAME, no gain), SOG
  defense-surprise shadow (retired 2026-11-16, worse than V2). The model
  prices each player alone; the open question is portfolio exposure.
- At review: from the station downloads, grade plays by how many same-side
  plays shared a team and game (1, 2, 3+), and by opponent goals-against
  rank; W/L by level, all then two-sided only.
- Result 2026-12-06 (operator "run stacked plays check"; scratch `tmp/stacked_plays.py`, output `tmp/stacked_plays.txt`,
  rows `tmp/stacked_plays_rows.csv`). Station NHL SOG/Points bets 10-01..12-05, 1,194 matched to a team and game (2 not);
  stack = same team, game and side; opponent goals-against rank uses only games before the bet's date; market lines = 2+
  books price both sides (weekly-review definition), 850 bets from 10-10.
  - Stacking does not lose money. All bets: single plays 202-170-4 -6.7% ROI (376), stacks of 2 210-145-3 +2.7% (358), 3+
    261-189-10 -0.7% (460). Market lines: -7.7% / +4.8% / -1.6%. SOG Unders in stacks of 3+ +20.8% (95); Points Unders in
    stacks of 3+ -10.2% (193), but Points Unders alone are -12.7% (113), so that is the Points Under problem (P2.99/P2.103),
    not the stacking.
  - The 11-19 case did not repeat: Unders stacked 2+ against the bottom-8 defences +5.6% (152; market lines +6.5%, 132).
    Opponent defence shows no order: Overs win against the top 8 (+6.1%) and the bottom 8 (+0.9%) and lose in between.
  - Stacks do move together: Under stacks of 2+ lost every play 22 times against 10.5 expected if the plays were
    independent (station No-Vig per play), Over stacks 21 vs 15.9. Same money on average, bigger single-game swings.
  - Decision 2026-12-06: no stacking rule; item closed and taken off the weekly review list.

### P2.62 Morning-to-afternoon market move vs the model's results (research, 2026-11-18)

- Status: **OPEN, research only; no rule or model change.** Operator asked whether line
  movement could stand in for lineup news ("sudden jumps or big ev/edge changes"), then "run the
  test", and added "exchanges may move quicker than books".
- Script: `backend/nhl/scripts/research_nhl_market_move_vs_model.py` (reuses
  `research_nhl_qualified_plays_vs_market` rows, quotes, books and search filters; placeholder
  pairs dropped at `two_sided_lines.HOLD_CAP`). Output
  `artifacts/analysis/nhl/market_move_vs_model_2026-11-18/`. P2.28 measured how prices move
  through the day; this grades plays by the direction of the move. Morning = quotes to 06:30 PT,
  play priced at the best operator book at 1 PM PT. SOG V2 14 slates, Points c940ae2f 9 slates
  (both times quoted). Groups: toward the model's side (>= +1 point), flat, away (<= -1).
- Hypothesis "edge grew during the day = market moved away on news = plays lose": **not
  supported.** Away plays matched their price (every positive edge, two-sided: 474 plays, win
  48.9% vs price 48.9%); in the searches they did better (32 plays, 68.8% vs 54.8%, small).
- The losing group is the other one: market moved **toward** the model's side. Every positive
  edge, two-sided: 380 plays, win 49.7% vs price 55.4% (-5.7 points, about 2 SE); searches 27
  plays, -9.3.
- Split by venue (scratch `tmp/move_by_venue.py`; exchanges novig, kalshi, prophetx,
  betopenly): exchanges move more (mean 1.13 vs 0.91 points) and track the sportsbooks loosely
  (correlation 0.35). Exchange moved toward the model: 461 plays, 46.6% vs 54.0% (-7.4, about 3
  SE); searches 44 plays, -10.3. Sportsbooks moved toward the model: 392 plays, -0.3. Exchange
  toward with books flat: 286 plays, -9.2.
- Unverified explanations: thin exchange liquidity moved by model-following money (the
  operator's own Novig bets fall inside the window, as may other 8rain users'), so the move is
  not information; or the 1 PM best price is a book that did not move.
- Own-bets check (operator: "Yes, check it"; scratch `tmp/move_vs_my_bets.py`, station history
  `tmp/betonline_history/8rainstation_2024_01_to_2026_11_16_graded.csv`): 492 NHL SOG/Points
  bets 10-25..11-14 (Novig 368), 250 matched to priced plays. The operator bet 9% of the
  exchange-toward plays (44 of 477) against 7% of the rest. Plays they did **not** bet still
  lost in that group (433 plays, 46.9% vs price 53.7%, -6.8), so their own bets do not explain
  the effect. Their bets in it: 44 plays, -5.0 (away +5.8, flat +4.1).
- Other explanations ruled out (2026-11-18): the one other user of the model bets near puck drop,
  after the 1 PM window (operator). Stale price (`tmp/move_stale.py`): losses hold whether the
  play's own book moved (exchange -4.8, 164 plays) or did not (-7.4, 191). Spread distortion
  (`tmp/move_tight.py`): limiting exchange pairs to hold <= 1.05 leaves -6.0 on 286 plays, and
  hold changed alike in every group. By side, the toward losses sit mostly in Unders (Points
  Under, lines 0.5 and 1.5, -13.9 on 100, SOG Under -5.6 on 167; SOG Over -4.9 on 138, Points Over
  -2.2 on 72). Cause unknown; one reading is that exchange moves toward a side are retail money
  that overshoots, not information.
- Open: regrade at the 11-28 review with more slates before any skip rule is proposed.

### P2.61 Two-sided market includes exchange placeholder sides (SOG)

- Status: **FIXED 2026-11-17 (operator: "Yes, apply it"; going forward only)**. Found while
  checking the operator's 11-17 searches: the input watch showed SOG 1.5
  "market 46%" for stars (McDavid, Kempe, Forsberg; model 80%+). The morning
  observation has two books quoting their 1.5 Under at about -14,000 against
  an Over of -475; each book's own no-vig (Over / (Over + Under)) then gives
  about 46%, and with only two or three books quoting both sides the median
  takes it. The 8rain export itself is correct (McDavid 1.5 Over -408).
- Not a data error (operator 2026-11-17): prediction markets and exchanges
  must show both sides, so where a traditional book would drop a side, an
  exchange shows a thin resting order at an extreme price (Under about
  -14,000). That side is effectively not offered and should be treated like a
  side a book dropped (the line is one-sided for that venue), not as a price.
- Source: book pairs whose implied probabilities sum far above 1, almost all
  ProphetX (1,679 SOG pairs 2026-10-25..11-16) and Novig (373), a few Hard
  Rock; Points is barely affected (Kalshi 89, ProphetX 136).
- Size (pair sum above 1.15 treated as broken, `two_sided_lines` keys
  2026-10-25..11-16): SOG 5,413 two-sided keys; 393 exist only because of a
  broken pair and 207 more move over 2 points. Points 7,132 keys; 15 lost,
  28 move.
- Effect on measurements: SOG V2 vs market on clean pairs (4,638 rows) is
  V2 0.6132, market 0.6143, V2 minus market -1.11 x1000 [-4.33, 2.40]; by
  line 1.5 -0.88, 2.5 +2.36, 3.5 -7.21 [-12.7, -0.67]. The "V2 0.6023 beats
  market 0.6049" reading (P2.51, P2.59, P2.60) came largely from the broken
  rows: V2 is about even with the market, not ahead. P2.59 retirements were
  judged against V2, so they stand. Points readings are essentially
  unaffected.
- Affected code: `backend/nhl/two_sided_lines.py` `load_evidence` (weekly
  evaluation, search table, shadow grades) and `backend/nhl/input_watch.py`
  `_market`; neither drops broken pairs. Proposed fix: drop a book's pair
  when its two implied probabilities sum above a hold cap before the no-vig
  median (cap to be confirmed), and say so in the weekly evaluation contract.
- Fix applied 2026-11-17: `two_sided_lines.HOLD_CAP = 1.15`. `load_evidence`
  drops a book's pair above the cap from both the two-sided keys and the
  no-vig median (weekly evaluation, daily summary two-sided level, search
  table, shadow grades); `input_watch._market` drops it from every watch
  market figure. A key whose only both-sides book is a placeholder is no
  longer two-sided. Daily Capture Contract updated (two-sided level and
  input watch). Saved reports are not restated; past readings were already
  corrected above. Tests in `test_two_sided_lines.py` and
  `test_input_watch.py`.
- Same check: 11-17 SOG search counts were normal for an 11-game slate
  (morning prices at BetOnline / Novig / Kalshi / Pinnacle: 7 Over 1.5 at
  edge 6+, 1 Under 1.5 at edge 10+, 0 Over 2.5 at edge 4+; other 11-game
  slates 6-14 Over 1.5). Median Over 1.5 edge was -2.1 points, among the
  lowest this season, so prices sat closer to the model than usual.
- SOG 1.5 W/L by edge band at the operator's books (operator: "Yes, run it";
  `research_nhl_sog_edge_band_wl.py`, `sog_edge_band_wl_2026-11-17/`; V2
  2026-10-25..11-14, best of BetOnline / Novig / Kalshi / Pinnacle, model in
  the search's fair window; two-sided = 2+ other books with pair sums at or
  under 1.15). Over 1.5 at 1 PM prices (21 slates), all priced, won vs price
  implied: 2-4 points 61.8% vs 64.5% (173 plays); 4-6 66.7% vs 61.2% (102);
  6-8 62.3% vs 57.8% (61); 8-10 63.3% vs 58.3% (30); 10+ 50.0% vs 55.1% (28).
  Two-sided only: 2-4 54.1% vs 59.8%; 4-6 64.6% vs 58.7%; 6-8 63.0% vs 56.1%;
  8-10 60.7% vs 57.4%; 10+ 48.1% vs 54.6%. Morning prices (14 slates): 4-6
  60.0% vs 61.7% (70); 6-8 78.9% vs 59.5% (38); 10+ 42.1% vs 56.4% (19).
  Reading: 4-6 is about even with 6-10 at 1 PM but not at the morning price;
  each band is 30-100 plays (win-rate se 5-9 points), so no threshold change
  is supported yet. 10+ lost to its price at both times (the largest
  disagreements are where the model misses something). Revisit at the
  11-28 filter review with more slates.

### P2.60 SOG: listed-player gap, game lines and PP unit (research, 2026-11-16)

- Status: **SHADOW RUNNING 2026-11-20** (operator: "SOG PP-unit shadow", replacing the
  2026-11-16 "Not now"; was OPEN, research done). Operator "proceed" (SOG
  work after P2.59). Read-only scripts; outputs under `artifacts/analysis/nhl/`.
- Listed players (`research_nhl_sog_listed_players.py`,
  `sog_listed_players_2026-11-16/`): unlike Points (P2.55, about 3 points low
  on listed player-games), SOG has no overall listed gap. P(Over 1.5) actual
  vs model: holdout 2026-01..04 (13,475 rows, 48 slates, 36% listed) listed
  0.610 vs 0.607, unlisted 0.325 vs 0.331; live 2026-10-25..11-14 (5,208
  rows, 46% listed) listed 0.589 vs 0.593, unlisted 0.274 vs 0.284.
  Mid-band patterns repeat in both windows: listed players in the middle
  shot-rate fifth are underpredicted (+4.9 points, se 2.2 holdout; +6.4, se
  2.5 live) and unlisted players in the fourth fifth overpredicted (-8.3, se
  1.9; -15.5, se 4.9). Not acted on.
- Game lines and PP unit (`research_nhl_sog_game_lines_ppunit.py`,
  `sog_game_lines_ppunit_2026-11-16/`): the Points inputs
  (`points_candidate_shadows.TOT`, `.PPU`) added to the V2 recipe. Holdout
  (24,215 rows) Poisson log loss vs the refit V2 recipe x1000: game lines
  -0.86 [-1.71, -0.05], PP unit -0.80 [-1.55, -0.10], both -1.13 [-2.16,
  -0.12]. Live from 2026-11-02 (3,351 player-games with every input; earlier
  slates lack morning totals and the research PP-unit build) vs V2's own
  predictions: game lines +0.73 [-1.20, 2.84], PP unit -0.97 [-2.75, 0.71],
  both -0.88 [-3.18, 1.22]. Two-sided lines (3,438 rows): market 0.6002, V2
  0.5963, PP unit 0.5948, both 0.5944.
- Reading: the direction favours PP unit (with or without game lines) in both
  windows, but the gain is about one-sixth of what the same inputs gave Points
  (about 7 x1000 on two-sided lines), and live intervals include zero. V2
  already beats the market on SOG. A shadow arm (PP unit, or PP unit + game
  lines) is possible on the Points shadow framework. Operator 2026-11-16:
  "Not now" (no SOG shadow started; the listed-player mid-band patterns stay
  unacted on). The gain alone is too small to justify a shadow; revisit
  bundling PP unit (and game lines) if another SOG contributor turns up.
- Mid-band follow-up (operator: "go ahead and check if there is something
  there"; `research_nhl_sog_listed_band_profile.py`,
  `sog_listed_band_profile_2026-11-16/`). Within the same fifth, listed
  players carry about 1 more minute of TOI, more PP time, more PP1 games and a
  rising last-game TOI; unlisted fourth-fifth players a falling one. So
  listing tracks current role. Holdout: the miss lines up with last-game TOI
  vs last-10 (lowest quartile, unlisted -3.7 points; highest, listed +5.7).
  Recent-role inputs (last-game and last-3 TOI, TOI trend, last-game SOG,
  last-3 attempts) added to the V2 recipe: holdout -1.45 x1000 [-2.55,
  -0.35] (with PP unit -1.82); live +0.21 [-1.79, 2.17] vs V2 and two-sided
  0.6042 vs V2 0.6023 (market 0.6049). The holdout pattern by TOI trend does
  not repeat live. Reading: no second contributor; the PP-unit arm stays on
  hold.
- Listed flag as an input (operator: "test using books listed";
  `research_nhl_sog_listed_input.py`, `sog_listed_input_2026-11-16/`).
  Timing: live, 91% of the day's final SOG listings are already up in the
  morning observation (by 06:30 PT) and every morning listing stays listed;
  history has only the 7 pm ET snapshot, from 2025-10-07, so training is
  2025-26 only (evening flag). Listed share differs: 36% of player-games in
  the 2025-26 holdout snapshot, 54% (morning) / 59% (final) live.
  Holdout 2026-01..04 vs the same recipe without it, Poisson x1000: listed
  -1.57 [-3.30, -0.04], number of books listing +0.19. Live with the morning
  flag: listed -0.66 vs the same recipe (the 2025-26-only recipe is itself
  +3.46 [0.71, 6.08] worse than V2); two-sided lines listed 0.6058, books
  0.6049, recipe 0.6053, V2 0.6023, market 0.6049. Reading: no gain live;
  not a contributor. The SOG PP-unit arm stays on hold.
- **Shadow built 2026-11-20** (operator: "SOG PP-unit shadow"). Arms `SOG_PPU`
  (`162db2c0…`, V2 inputs + PP unit) and `SOG_TOT_PPU` (`52d72ce8…`, + morning
  game lines), `backend/nhl/sog_candidate_shadows.py`, freeze
  `scripts/freeze_nhl_sog_candidate_shadows.py`, runner
  `scripts/run_nhl_sog_candidate_shadows.py` (scheduled step 07, non-blocking),
  grader `scripts/grade_nhl_sog_candidate_shadows.py`. Trained on V2's own
  frozen frame (90,598 rows; V2's refit on it reproduces V2 exactly), so each
  arm differs from V2 only by the added inputs; training coverage PP unit 98.9%,
  game lines 100%. Live parity on the 11-15 post-correction run: 180 of 180
  player-games equal on every input. 11-16..11-19 scored retrospectively from
  the runs' own files (13 runs). First read, 4 slates, 1,000 player-games, x1000
  vs V2: 1.5 PPU -0.65 / TOT_PPU -0.55; 2.5 -0.07 / -2.43; 3.5 +0.53 / +0.26.
  Two-sided lines only 91 rows (market 0.6032 / V2 0.5694 / PPU 0.5658 / TOT_PPU
  0.5652 at 1.5, 36 rows): far too few to read. Review at the 11-28 filter
  review with the other month-end grades; no promotion without operator
  approval (route A).

### P2.59 SOG shadow review: which shadows still earn their keep

- Status: **RETIRED 2026-11-16** (operator: "Retire all twelve"; reviewed the same day, operator: "examine sog
  shadows and determine which if any are beyond being useful").
  `backend/nhl/scripts/research_nhl_sog_shadow_review.py` (read-only; output
  `artifacts/analysis/nhl/sog_shadow_review_2026-11-16/`). Every running SOG
  shadow's latest pregame prediction, 2026-10-25..11-14 (21 slates, about
  5,100-5,200 player-games each), against production V2's own predictions
  and the two-sided market.
- Shadows: formula family started when production was the Poisson formula
  (NHL_SOG_POISSON_FORMULA_V1, NHL_SOG_SHRUNK_RATE_K180_V1,
  NHL_SOG_D10_D20_DIVERGENCE_SHRINK_V1, NHL_SOG_D10_D20_FIXED_BLEND_50_50_V1
  and _25_75_V1, NHL_SOG_D10_STRUCTURAL_CORRECTION_V1; cli lanes) and the
  cold-start arms A, B, C, D, F, G (prediction-only observer,
  `run_nhl_sog_prediction_only_warn_only.py`; D is that lane's selected
  arm, not used by production or the 8rain export).
- Paired log loss vs V2 x1000 at 1.5 (interval) / 2.5 / 3.5:
  SHRUNK_180 +6.72 [3.16, 10.14] / +3.41 / +1.19; fixed blend 25/75 +14.77
  / +10.29 / +6.56; fixed blend 50/50 +17.57 / +13.97 / +9.12; structural
  +17.95 / +14.15 / +8.81; divergence +18.43 / +14.56 / +9.60; cold-start C
  +20.17, G +20.52, D +22.51, A +62.63, B +77.97, F +50.74; formula +30.41 /
  +27.02 / +18.45. Every interval at 1.5 excludes zero.
- Weekly paired Brier at 1.5 vs V2 (three weeks): every shadow worse in
  every week (SHRUNK_180 +2.3 / +2.9 / +3.3 x1000, the closest).
- Two-sided lines (5,019 rows): V2 0.6023, market 0.6049, SHRUNK_180
  0.6031, fixed blend 25/75 0.6123, others 0.614-0.680.
- Reading: none is better than production anywhere; V2 already carries the
  shrunk rate and recent rates as inputs, and beats the market. All twelve
  are candidates for retirement (operator decision; the 8-week rule has had
  three weeks against V2). Retiring the formula lane also removes the weekly
  gap table's "sog formula" comparator row.
- **Applied 2026-11-16**: `backend/nhl/cli.py` `RETIRED_SOG_SHADOW_LANES`
  (fixed blends, divergence, structural, SHRUNK_180, formula) close as
  `RETIRED` without scoring; `run_nhl_mainline_cross_market_capture_warn_only.py`
  no longer calls the SOG prediction-only observer (link status `RETIRED`;
  resilient cross-market grading reads only CAPTURED links, so it records no
  new SOG rows). Postgame grading of these shadows was already non-blocking.
  Tests `backend/nhl/tests/test_sog_shadow_retirement.py`; NHL suite passes.
  Captures and grades kept.
- **Defect found 2026-11-29 (weekly evaluation 11-28)**: production SOG
  candidates for every market comparison were located through the 25/75
  fixed-blend manifest (`export_nhl_all_candidate_evaluation.add_captured_sog_arms`),
  so after this retirement production SOG silently left the two-sided lines,
  the searches-vs-market table, the plus-money price view, the input watch's
  market explanations and SOG candidate-shadow grading from 2026-11-17 (W-L
  unaffected). Fixed: `production_sog_run` reads the run and feature cutoff
  from the production feature-input capture (`sog_feature_inputs`), which every
  daily run writes; same run and cutoff as the blend manifest on all 38 earlier
  slates. Cached 11-17..11-28 two-sided keys and prices regenerated; weekly
  evaluation and price view for 2026-11-28 rebuilt (SOG two-sided week 1,870
  picks; season 3,678). The 2026-11-21 report and price view (week
  11-15..11-21) were built without SOG for 11-17..11-21 and are left as
  written; the 11-28 season columns supersede them. Earlier note: the weekly
  build on 11-29 also failed on the retired formula lane's empty cached days
  (fixed the same day).
- Operator 2026-11-29: turn the formula shadow back on only if it tests better
  than the current model. It tested worse than V2 (above: +30.41 x1000 at 1.5,
  interval excludes zero), so it stays retired.
- Not covered by the review: the SOG defense-surprise shadow
  (`score_sog_poisson_defense_surprise_shadow.py`, written into the
  production prediction folder, on by default while the formula runs). It
  still runs; review or retire it as a separate decision.
- **Defense-surprise shadow reviewed 2026-11-16** (operator: "Yes, review
  it"; same script, now also reading
  `backend/nhl/data/processed/daily_runs/*/sog_predictions_wide_defense_surprise_shadow.csv`).
  Three variants on the formula's offense rate, vs V2 at 1.5 (interval) /
  2.5 / 3.5 x1000: defense blend w0.4 +15.45 [10.65, 20.32] / +16.20 /
  +11.81; projected a0.4 +29.55 [21.17, 38.07] / +27.43 / +18.70; projected
  a0.5 +29.65 / +27.65 / +18.89. Worse than V2 in all three weeks (Brier at
  1.5 +5.0 to +13.6 x1000). Two-sided log loss 0.6207 / 0.6315 / 0.6317 vs
  V2 0.6023 and market 0.6049. Same verdict as the other twelve.
  - **Retired 2026-11-16** (operator: "Yes, retire it"): `backend/nhl/cli.py`
    no longer runs it by default (`shadow_default = False`;
    `NHL_SOG_DEFENSE_SHADOW_ENABLED=1` still runs it for a replay; the
    variable is not set in `backend/.env` or the launch agents). Test in
    `test_sog_shadow_retirement.py`; NHL suite passes (860). No SOG shadow
    remains running.

### P2.58 Points shadow candidates on hold or proposed (bundled start)

- **2026-12-06: `TOTALS_PPU_3S_MRL` PROMOTED to Points production; 2f0824cf demoted to a
  shadow (operator "promote now and demote current production to shadow. we don't want to
  repeat that mistake by retiring").** Evidence, route-A shortfall, parity and rollback:
  `docs/nhl/model_promotion_rules.md` (2026-12-06 entry). Daily checks: the receipt's
  `production_model.source` (PRODUCTION_ARM vs CAPTURE_MODEL_FALLBACK); MRL vs 2f0824cf in
  `grade_nhl_points_candidate_shadows.py` (its "production" column is 2f0824cf). Open:
  watch top defense at 0.5 (n = 59, worse) and 2.5 early-season / low-usage tiers.
- **2026-12-06: station Points searches for MRL (operator "Yes, record them").** From the MRL
  backtest 11-16..12-05 (four books, best price before the prediction; fair x EV grid local in
  `tmp/roi/`, not committed): Points 0.5 Over EV 0 to 30, Fair Odds blank
  (+5.8%, 627); Points 0.5 Under Fair Odds -133 to -100 (model 50-57%), EV 0 to 10 (+10.8%, 213;
  EV alone lost -2.8% on 1,196); Points 1.5 Over EV 10 to 30, Fair Odds blank (+21.5% at 10-20,
  +56.9% at 20-30, n 72 / 25). The old Fair Odds -133 floor (October: the model overrated its
  underdog sides) is dropped for Overs: MRL's underdog Overs won 44.0% vs 42.5% expected, +7.8%.
  Weekly review register F9, F10 and the Under setting item; one 18-slate backtest, not live yet.
  Same day (operator "Yes, record it"): the Under search narrowed to Fair Odds -122 to -100
  (model 50-55%), EV 0 to 10: about +14.3% on 148 (8.2 a slate vs 11.8); the dropped 55-57% band
  returned +2.7% (65). Cells are small (about ±20 points each).
- **2026-12-08: team-sum scaling of MRL Points to the market's expected team goals (research only; operator, after ANA@OTT
  1-6 with 8 Anaheim Points Overs on the search: "the market knew ana would struggle to score against ott but we didn't").**
  MRL takes `team_implied_goals` but responds weakly: on 12-08 a 2.26-goal team summed 8.41 Points-Over-0.5 probability,
  Anaheim (2.71) 7.37, Ottawa (3.73) 8.06. Test: each team's player means scaled lambda x (c x implied / team sum)^alpha, c
  fitted on earlier slates only; MRL retro + live, 11-16..12-07 (20 slates, 5,559 player-games, 310 team-games). Scratch
  `tmp/roi/points_team_scale.py` / `.txt`.
  - Team level: model team sum vs implied goals corr 0.70, but vs actual team points 0.05; implied goals vs actual 0.23.
  - Log loss x1000 vs production at 0.5: alpha 0.25 -0.71 (SE 0.25), 0.5 -1.21 (0.50), 0.75 -1.51 (0.75), 1.0 -1.60 (1.00);
    better in both halves; gain mostly in high-total games (alpha 0.75: high -2.78, middle -1.61, low -0.15). 1.5 and 2.5
    smaller (-0.1 to -0.5).
  - ROI (four books, market lines, Points 0.5 EV 0-30): production Over +7.6% (664), Under -2.7% (1,293); alpha 0.75 Over
    +8.3% (747), Under -0.4% (1,228); alpha 1.0 +8.7% (805) / +0.6% (1,188). Production Overs on low-team-total games (bottom
    third) were +11.2% (202) over the span, so the ANA@OTT kind did not lose in total; the production weakness is Unders on
    high-team-total games (-9.1%, 530), which scaling eases (-6.5% to -7.7%, fewer bets).
  - Reading: a more accurate forecaster (about 2 SE at alpha 0.5-0.75, alphas not pre-registered); ROI change small. Not in
    production; promotion would follow docs/nhl/model_promotion_rules.md and needs the operator. 12-08 not graded yet.
- **2026-12-08: matchup from our own stats, no market (operator: "pit the player against shots allowed"; conversion =
  goals per SOG).** ANA@OTT prompt: ANA 3.7 goals/game on 14.0% shooting (2nd) from 26.6 SOG (22nd); OTT allows 10.3%;
  26.6 x 10.3% = 2.74, the market's 2.71. Test (scratch `tmp/roi/points_conversion_matchup.py` / `.txt`, constants fixed
  before grading): goals = production SOG expected shots x player conversion (this season, shrunk 100 SOG to this season's
  league 11.5%) x opponent factor (goals per SOG allowed, shrunk 400 SOG, over league; range 0.83-1.19); assists = shrunk
  assists per game x team factor (team expected SOG over its SOG per game x opponent factor). 11-16..12-07, 20 slates, 5,540
  player-games.
  - Signal: team factor vs actual team points corr 0.01 (market implied goals 0.23 on the same span). Opponent save rate
    alone as a multiplier on MRL: log loss 0.5 -0.04 (SE 0.45) at alpha 0.5, +0.37 at 1.0; 1.5 and 2.5 within 0.2.
  - Built from scratch (PURE): +13.5 x1000 at 0.5 (SE 3.9), much worse; Overs +0.4% vs production +7.6%.
  - MRL x team factor: worse (+0.6 / +5.6 at alpha 0.5 / 1.0); its level ran high (listed players' expected SOG exceed the
    team's SOG per game; mean points 0.50-0.55 vs 0.47 actual), but the factor carries no signal either way.
  - Reading: the ANA@OTT arithmetic did not generalize. Season shooting % and team save rate allowed do not predict tonight's
    team scoring over 20 slates; the market's total does (0.23). Likely what the market has that season rates lack: the
    confirmed starting goalie (team-level save rate mixes starters and backups; no pregame starter source yet, P2.41) and
    same-day lineup news. Next candidate: starting-goalie save rate as the opponent factor once a pregame starter source exists.
- **2026-12-08: team scoring by opponent defense, every team, 2023-24..2026-27 (operator: "anaheim can't be the only team";
  "this is about how the model evaluates hockey", not ROI; measures wanted: fluidity and depth).** NHL API schedules, cached
  `tmp/roi/team_games_2023_2026.csv`; scripts `tmp/roi/team_matchup_swing.py`, `tmp/roi/team_matchup_pregame.py`.
  - Anaheim vs opponent goals-allowed thirds (season-end): 2.28 / 3.13 / 3.45 goals per game over four seasons; every season
    the same order. Against OTT since 2023-24: 5-1, 2-1, 4-3, 1-5, 2-3, 0-2, 6-3, 1-6.
  - League, season-end thirds (hindsight): stingy 2.7, leaky 3.4-3.7; swing 0.53-0.94 goals a season. Every team bends.
  - Defense known before the game (to-date goals allowed per game blended with last season, K games): swing 0.32 (K 0),
    0.36 (K 20), 0.39 (K 40), about 12%; October-November 0.12 with this season only vs 0.36 with 40 games of last season.
    Longer history is what makes the opponent measure usable early.
  - Team-specific extra swing (Anaheim 1.16 vs league 0.75) does not repeat season to season (correlations -0.20..0.15);
    spread across teams (sd 0.42) is what game-to-game scoring alone gives (0.46). The general opponent effect repeats; a
    team's own sensitivity to it did not in these four seasons.
  - Production Points (MRL) has no opponent goals-allowed, save-rate or goalie input; its only opponent inputs are top and
    depth defense shot attempts against (plus the market's totals). Earlier opponent tests (11-01, rolling last 20, this
    season only) measured about 10% and were judged on all-row log loss. Next: matchup-first Points (opponent defense from
    this season plus prior seasons, player and team level, projected starter), judged first on whether it reproduces the
    team-by-defense pattern above, then accuracy, then ROI.
- **2026-12-08: matchup-first Points, first build (operator "Yes, build it"; research only, production unchanged).**
  `backend/nhl/scripts/research_nhl_points_matchup.py` (report `artifacts/analysis/nhl/points_matchup_2026-12-08/report.md`).
  Opponent defense = goals allowed per game to date blended with 40 games of last season, factor F over the day's mean;
  player points ~ baseline x F^beta (baseline: season-to-date points per game blended with 20 games of last season).
  - Production (MRL) already bends 0.29-0.42 by role (within player), about the three-season history value (0.21 +- 0.05;
    by season 0.32, -0.06, 0.45). Adding the history gap (arm MATCHUP) bends less and is worse (+0.40 x1000 at 0.5).
  - This season bends far more: beta 0.98 +- 0.15 at 11-16, 1.06 +- 0.12 at 12-07 (team goals swing stingy to leaky
    defense, pregame-known: 2026-27 Oct 0.54, Nov 0.60, Dec 0.97 vs prior seasons 0.12-0.52 for the same months).
  - Arm MATCHUP_SEASON: production x F^(this season's beta, walk-forward, shrunk toward history with the between-season
    spread 0.27 - production's 0.37). 11-16..12-07, 20 slates, 5,559 player-games:
    - Gate 1 (team points stingy to leaky): production +0.53, MATCHUP_SEASON +1.36, actual +1.79 (stingy 7.46 vs actual
      7.74: overshoots there).
    - Gate 2 log loss x1000: 0.5 -0.94 (SE 0.42), leaky-defense games -2.81; 1.5 -0.55; 2.5 -0.37.
    - Gate 3 ROI (four books, EV 0-30): 0.5 Over +5.6% (680) vs +7.6% (664); 0.5 Under +0.5% (1,294) vs -2.7% (1,293);
      1.5 Over +16.2% (289) vs +4.0% (273); 1.5 Under +0.7% vs -1.0%.
  - ANA@OTT 12-08: OTT's blended rating 2.90 (factor 0.92; this season alone 2.73), Anaheim players x0.957, about 1.5
    points off each 0.5 Over; Carlsson and Sennecke would fall below the Novig price, Granlund, Solberg, Killorn stay Overs.
    The 40-game last-season blend dampens a defense that changed this year, and Anaheim's own finishing (14.0%, 2nd) is not
    in this layer.
  - Is this season different (operator, same day)? Same date (Oct 1 - Dec 7) beta: 2023-24 -0.50 +- 0.33, 2024-25 -0.18 +-
    0.13, 2025-26 0.42 +- 0.12, 2026-27 1.05 +- 0.12; rest of prior seasons 0.48 / 0.01 / 0.47. By month this season 0.90 /
    1.13 / 1.33. Defenses are more spread: goals allowed per game sd 0.46 to Dec 7 (prior 0.35-0.43), points allowed per
    game VAN 11.9, SJS 10.4 vs CAR 5.9, MIN 6.4. Without VAN 0.92; without VAN, SJS 0.80; without those and CAR, MIN 0.59
    +- 0.16. Reading: different, partly because the extremes are wider, still above prior seasons without them.
  - Shadow added 2026-12-08 (operator "Yes, add the shadow"): derived arm `MATCHUP_SEASON` (`backend/nhl/points_matchup_shadow.py`,
    runner and grader hooked; contract section "Points candidate shadows"). Regular-season games only (preseason excluded);
    retro 11-16..12-08 from data before each slate: beta this season 0.88-0.98 (SE 0.11-0.14), used 0.74-0.86. Grader
    11-16..12-07: log loss vs 2f0824cf 0.5 -5.29 (MRL -4.43), 1.5 -3.00 (-2.46), 2.5 -1.82 (-1.45); two-sided 0.5 lines
    0.6462 vs market 0.6466 and MRL 0.6475; 1.5 0.3878 vs 0.3933; 2.5 0.2485 vs 0.2538. Live from 12-09.
  - Promotion bootstrap 2026-12-09 (operator "run the bootstrap"; `tmp/roi/matchup_bootstrap.py`, paired, 5,000 resamples
    of slates, vs production TOTALS_PPU_3S_MRL, 11-16..12-08, 21 slates, scored after the fact). x1000, negative = shadow
    better [95%]: Points 0.5 all player-games log loss -1.06 [-1.90, -0.31], Brier -0.49 [-0.88, -0.14]; two-sided 0.5 lines
    -1.59 [-2.75, -0.51], Brier -0.73 [-1.29, -0.21]; better in 3 of 4 weeks. 1.5 and 2.5 better, intervals reach zero
    (two-sided 1.5 -1.38 [-2.84, +0.09]). No segment worse. Route C needs 2 live weekly evaluations (12-13, 12-20).
  - **Promoted to Points production 2026-12-10** (operator "for points I would like to override the 12-13 review and send the
    arm into production"; route C not complete). Live 12-09 (107 player-games) log loss vs MRL: 0.5 0.5488 vs 0.5557, 1.5
    0.2401 vs 0.2410, 2.5 0.1319 vs 0.1344. Production path on the 12-10 19:33 UTC capture: equal to the shadow output.
    Identity `bd6ebcef…`; rollback `PRODUCTION_DERIVED = None`; MRL is the per-slate fallback and stays a graded shadow.
    The 12-13 and 12-20 weekly reviews read it vs MRL; watch the stingy-defense overshoot (gate 1) and the 0.5 Over ROI.
  - Open: this season's defense weight vs last season's (K); offense-side layer (team and
    player finishing against league, the ANA side); projected starting goalie; rookie rating at observed rate.

- Status: **STAGE 1 RUNNING 2026-11-16** (was HOLD: start Points shadows together so
  candidates can run side by side rather than one at a time. Production is
  2f0824cf (P2.57).
- Proposed:
  - **Game total + PP unit** (P2.55): implied team goals, game total and
    win probability from the morning lines, plus PP1 last game, PP1 share of
    the last five, PP rank last game. Live two-sided log loss 0.6539 vs
    production 0.6607 and market 0.6535; holdout -0.80 at 0.5. Live path
    needed: morning game lines from the daily captures (collected since
    11-01) and PP unit from the stored logs.
- On hold:
  - **xG + shooting %** (P2.46): holdout -0.65 / -0.58 / -0.26 x1000; live
    within noise. Live path needs a daily play-by-play pull.
  - **PP points component, P1 / P2** (P2.52): small holdout gain (P1), P2
    narrows the top-unit miss; operator "Not yet". Different from PP unit:
    it models the player's PP scoring rate times expected PP minutes, while
    PP unit is deployment (first unit or not).
  - **Three training seasons** (P2.46 candidates): closes about 40% of the
    live level gap; no holdout left once 2025-26 is training.
  - **Relative shot inputs** (P2.46): small gain, superseded in effect by xG.
- Retired: per-minute shadow (2026-11-16). Removed: listed-player training.
- Before starting: decide the arms (likely game total + PP unit as the
  main arm, with xG and three seasons as variants) and build the live
  inputs once, shared with SOG if the SOG work uses the game lines.
- **Stage 1 built and running 2026-11-16** (operator: "proceed with building
  points shadows before sog work"; shadow length may be reduced later).
  Arms `TOTALS_PPU_2S` (`05c0e3db…`) and `TOTALS_PPU_3S` (`f41755c5…`),
  `backend/nhl/points_candidate_shadows.py`, freeze
  `scripts/freeze_nhl_points_candidate_shadows.py`, runner
  `scripts/run_nhl_points_candidate_shadows.py` (scheduled step 06), grader
  `scripts/grade_nhl_points_candidate_shadows.py`. Parity: captures before
  the P2.45 correction hold pre-correction PP TOI (11-05..11-14 match 68-72%
  on PP rank), so parity uses the 11-15 post-correction capture: all inputs
  equal (180 player-games) after two fixes: PP-rank ties broken by
  player_id in both builders, and a frozen previous-season tail (last five
  2025-26 games per player) for players with few games this season. Game
  lines: one rule for research and live (latest non-CLOSING observation by
  06:30 PT, else the day's first). 11-16's four captures scored; 15 of 109
  rostered players without games this season have no PP inputs, as in
  production. Research numbers unchanged after the fixes.
- Stage 2 value check before building the daily feeds, 2026-11-16 (operator:
  "Yes, build stage 2"). `backend/nhl/scripts/research_nhl_points_stage2_value.py`
  (read-only): each candidate on top of the stage-1 inputs (production +
  game lines + PP unit), same recipe and training rows, x1000 vs that base:
  - + xG: holdout -0.27 / -0.01 / -0.22 (span zero); live (11-01..11-14)
    +0.97 / +0.29 / +0.39.
  - + PP points component: holdout -0.08 / -0.32 [-0.66, -0.01] / -0.16;
    live -0.62 / +0.70 / +0.19.
  - + both: holdout -0.50 [-0.93, -0.06] / -0.50 [-0.87, -0.14] / -0.32
    [-0.56, -0.09]; live +0.33 / +0.87 / +0.05.
  - Live two-sided Points 0.5 log loss: market 0.6535, stage-1 base 0.6538,
    + xG 0.6550, + PP points 0.6538, + both 0.6541.
  - Reading: once game lines and PP unit are in, xG and the PP points
    component add a little on the holdout and nothing live. Stage 2 (two
    new daily pulls: play-by-play per finished game and the official
    power-play report per date) is paused for the operator's decision.
  - **Skipped 2026-11-16** (operator: "skip and move to sog"). Not built;
    the stage-1 arms are the Points shadows.

- ROI check 2026-12-06 (operator: "what is needed is points to return investment ... I'm not sure waiting any longer is
  going to change anything", then "Yes, run it"). Scratch `tmp/roi/points_shadow_roi.py`, output `tmp/roi/points_shadow_roi.txt`.
  Every arm and production priced like the weekly EV band review (best price before the prediction, market lines = 2+ books
  price both sides), each arm against production on the same player-games. Points 0.5, your four books:
  - Production, 18 slates 11-16..12-05: EV 0+ Over +4.3% (569), Under -1.9% (1,404); EV +10+ Over +2.3% (116), Under -7.7% (495).
    The loss sits in the high-EV Unders.
  - TOTALS_PPU_2S / TOTALS_PPU_3S (18 slates; better log loss): no ROI gain. EV 0+ Over +4.4 / +3.9, Under -2.1 / -3.1; EV +10+
    Unders -6.4 / -4.0 against production -7.7.
  - MRL arms (3-4 slates from 12-02): TOTALS_PPU_3S_MRL EV 0+ Over +5.5% (143) vs production -1.7% on the same games, Under -3.5%
    (270) vs -6.9%; B23 EV +10+ Under +0.2% (68) vs -7.3%. Too few slates to decide; the only arms ahead on both log loss and ROI.
  - Reading: log-loss gains alone have not turned into money; no arm yet fixes the high-EV Unders over a full sample.
- Scored back 2026-12-06 (operator: "score back"; "is there room for further improvement with a calibration add?"). Every arm
  scored retrospectively on each slate's last Points capture before the first puck drop, 11-16..12-05 (18 slates), into
  `artifacts/analysis/nhl/points_candidate_shadows_retro_2026-12-06/` (live forward record untouched; `tmp/roi/points_retro_score.py`).
  Retro scores equal the live scores exactly where both exist (12-03, 12-05). MRL inputs on about 90% of players, as live.
  Labelled retrospective: the MRL arms were chosen on 12-02. Comparison `tmp/roi/points_shadow_roi2.py` / `.txt`: 5,200
  player-games scored by every model, market lines, best price before the prediction. Four books, ROI (plays):
  - Points 0.5, EV 0+: production Over +4.3 (569) / Under -1.9 (1,404); TOTALS_PPU_3S_MRL +6.1 (628) / -2.5 (1,202);
    B23 +3.7 (569) / -2.3 (1,345). EV +10+: production Over +2.3 (116) / Under -7.7 (495); MRL +10.4 (99) / -0.6 (261);
    B23 -3.4 (76) / +5.1 (325).
  - Points 1.5 Over, EV 0+ / +10+: production -10.3 (252) / -28.5 (113); MRL +5.6 (270) / +23.9 (107). Points 2.5 Over EV 0+:
    production -67.2 (54); MRL +48.4 (60). Unders at 1.5 and 2.5 about 0 for every model.
  - Log loss, all player-games: MRL best or tied at every line (0.5: 0.6008 vs production 0.6051; 1.5: 0.2595 vs 0.2616;
    2.5: 0.0846 vs 0.0859); B23 0.6007 / 0.2596 / 0.0845.
  - Calibration (walk-forward Platt per line, fitted only on earlier slates from slate 6; measurement only, P2.78 rule): worse
    log loss for every model at every line, and lower EV 0+ ROI in most cells (production 0.5 Over +3.3 -> -2.0, Under
    +1.1 -> -3.6). No room from a calibration layer on these slates.
  - Reading: TOTALS_PPU_3S_MRL is the first Points candidate ahead of production on both log loss and ROI across a full
    sample, and it removes most of the high-EV Under loss. B23 is the alternative for 0.5 Unders. Promotion needs the operator
    (docs/nhl/model_promotion_rules.md).
  - Route A paired test (x1000, 95% slate-clustered interval, 5,200 paired player-games per line, 3 weeks 11-16..12-05):
    TOTALS_PPU_3S_MRL log loss / Brier 0.5 -4.31 +-1.93 / -1.80 +-0.82; 1.5 -2.16 +-1.94 / -0.54 +-0.50; 2.5 -1.33 +-1.30 /
    -0.07 +-0.13. B23 0.5 -4.42 +-1.58 / -1.86 +-0.72; 1.5 -2.02 +-1.48 / -0.47 +-0.46; 2.5 -1.45 +-1.35 / -0.08 +-0.14.
    Better in 3 of 3 weeks for both. Short of route A on time: 3 retrospective weeks, not 4 shadow weeks.
### P2.56 Biggest model-vs-market disagreements: which side was right, by reason

- Status: **MEASURED 2026-11-16, no decision** (operator "Yes, run it", after
  asking whether surfacing past winners and losers reveals shortcomings:
  single results do not, groups by reason can).
- Method: `backend/nhl/scripts/research_nhl_disagreement_reasons.py`
  (read-only; output `artifacts/analysis/nhl/disagreement_reasons_2026-11-16/`).
  The input watch's 10 biggest model-above-market disagreements per lane and
  slate (two-sided lines) with the watch's reasons, 2026-10-28..11-15
  (19 slates, 358 graded on official postgame outcomes). Model = the
  production model that day as the watch recorded it: 338 plays are retired
  models, 20 the current ones (too few to read on their own).
- SOG (181): the model was closer than the market. Overs won 70.4% vs market
  59.3%, model 75.0% (81, z +2.1); gap 20+ won 21 of 23. Model right most on
  heavy shooters: season shots high vs market peers 95% (22), PP TOI or shot
  rate outside the training range 80-92% (30, 13-17). Market right on TOI
  low vs market peers (30%, 10), opponent shots-against high (42%, 12) and
  defensemen (59% vs market 60%).
- Points (177, all but 7 Unders): the market was closer. Unders won 59.4% vs
  market 61.2%, model 74.4%. Model right only on few games played (74%, 19;
  70% vs market peers, 27). Market right on TOI outside the training range
  (31%, 16), shots low vs market peers (33%, 15), TOI low vs peers (51%, 35),
  role change vs last season (56% vs market 63%, 39).
- Reading: big SOG disagreements on high-volume shooters lean model;
  big Points Unders on low-TOI, low-shot or role-changed players are model
  error. Counts per reason are small (10-51) and reasons overlap; retired
  models. Measurement only; feeds the 11-28 filter review and the Points
  minutes/role work (P2.52), no filter or model change.

### P2.55 Qualified plays vs the market consensus (current models)

- Status: **MEASURED 2026-11-16, no decision** (operator "start measurement").
  Why: the operator's 8rain history (2024-01..2026-11, graded copy outside
  the repo) won about what the other books' no-vig price said, while the
  wager fair odds showed 10-13 point edges. The fair odds were 8rain's own
  weighting before April 2025 (overstated about 4 points) and our model's
  (P3) after (overstated 10-13); history covers retired models only.
- Method: `backend/nhl/scripts/research_nhl_qualified_plays_vs_market.py`
  (read-only; output `artifacts/analysis/nhl/qualified_plays_vs_market_2026-11-16/`).
  Current models' own predictions (SOG V2 10-25..11-14, 21 slates; Points
  c940ae2f 11-01..11-14, 14 slates); market = every book in the timestamped
  odds captures, last observation at or before 1 PM PT on game day and 30+
  minutes before the start (rerun 2026-11-16 after the operator noted bets are
  placed in the early afternoon and Kalshi quotes Points as
  `player_points_alternate`, first run missed both); play price = best of
  BetOnline, Novig, Kalshi, Pinnacle; market fair = median proportional no-vig of the other books quoting
  both sides (2 or more). Qualified = the operator's current searches.
- Qualified plays (won / model / market / price implied, ROI):
  - Points Under 0.5, 174 (12.4 per slate): 56.9 / 64.3 / 56.5 / 57.8, -1.3%.
    Only 5.8% had a price better than market fair.
  - Points Over 0.5, 21: 52.4 / 62.4 / 54.4 / 55.8, -7.7%.
  - SOG Over 1.5, 111 (5.3 per slate): 59.5 / 65.0 / 55.0 / 56.3, +5.5%
    (z +0.9 vs market).
  - SOG Under 1.5, 19: 57.9 / 67.4 / 51.1 / 54.1, +8.9%.
- Every positive-edge line and side by model-minus-market gap: Points wins
  track the market in every band (none above it). SOG wins track the market
  up to 6 points; at 3-6, 53.1 vs 51.5 (725); at 6-10, 53.6 vs 52.7 (526);
  at 10+, 58.0 vs 54.6 (238 plays, 11.3 per slate, z +1.1, ROI -1.1%).
- Reading: the current models still overstate their edge by 8-10 points on
  qualified plays; Points so far adds nothing beyond the market; SOG's large
  disagreements with the market are the one place leaning right (not yet
  conclusive). Measurement only; no filter, calibration or model change.
- **Weekly evaluation section added 2026-11-16** (operator "Yes, add it"):
  "Your searches vs the market" in `build_nhl_weekly_model_evaluation.py`
  (`SEARCHES`, `search_table`, `attach_prices`; prices from the plus-money
  price view's cached best prices at the operator's books, market from the
  existing two-sided no-vig median), current models only, so it starts at
  2026-11-15 (one slate so far). Tests in
  `test_build_nhl_weekly_model_evaluation.py`. First report: week ending 11-22.
- Done 2026-12-07 (operator: update the weekly search list before the 12-13 review): `SEARCHES` now holds the searches as
  saved in the station (register setting items): Points 0.5 Over EV 0-30; Points 0.5 Under fair -122..-100 EV 0-10; Points
  1.5 Over EV 10-30; SOG 1.5 Over fair -500..-133 Edge 6-10; SOG 1.5 Under EV 10+, fair blank. EV and Edge are after Novig's
  taker fee (`TAKER_FEE` 3% x (1 - P) of stake, applied to every best price as if taken at Novig; slightly undercounts
  no-fee books near a threshold). Searches read both sides of each prediction (`both_sides`, now with `market_p_side`), so
  fair-blank searches include the side the model makes the underdog. Check on the saved 12-05 rows (market filter by 2+
  books): SOG Under 1.5 four books 218 plays +18.1%, SOG Over 1.5 132 +14.5%, matching the 12-07 backtests. The Points
  rows there are the earlier model (2f0824cf): Points 1.5 Over EV 10-30 went 9-64 (-43%) on it; the MRL figures come from
  the 12-13 report on. Still open: update `SEARCHES` with each recorded station change.
- **Market timing check, 2026-11-16** (operator: the model and the books
  both lack lineups when lines open, so lineups are not the reason).
  `--market-time morning|1pm|close` (morning = quotes up to 06:30 PT, as
  the 05:45 run saw them; output folders `_morning`, `_close`). Points
  Under 0.5 qualified: morning 95 plays (9 slates with morning quotes)
  model 62.9 / market 55.1 / won 56.8; 1 PM 174: 64.3 / 56.4 / 56.9; close
  178: 64.5 / 56.7 / 57.3. The market barely moves from open to close and
  is already near the result at open; the model's 8-point gap is the same
  against the opening line. Lineups and late news are not the cause; the
  books open with a better estimate from the same morning information.
- **What the books weigh differently, 2026-11-16** (operator: "Yes, run
  it"). `backend/nhl/scripts/research_nhl_points_market_disagreement_by_input.py`
  (read-only; output `artifacts/analysis/nhl/points_market_disagreement_by_input_2026-11-16/`):
  every Points 0.5 player-game c940ae2f scored with a two-sided market,
  inputs from the latest pregame capture, by input quintile.
  - Overall: morning (1,032 rows, 9 slates) model 47.5% / market 49.5% /
    actual 50.2%; close (1,744, 14 slates) 45.2 / 47.4 / 47.4. The model
    sits about 2 points below the market and the market matches the result.
  - The difference is concentrated in low-usage, low-scoring players and
    vanishes for stars. Close market, lowest vs highest quintile, model
    minus market: scoring rate -5.0 vs -0.7, team shot share -4.5 vs -0.3,
    PP TOI -4.0 vs -1.1, TOI -4.1 vs -1.1, goal rate -4.8 vs -0.2. Morning
    lowest quintiles: TOI model 38.3 / market 42.2 / actual 44.2; scoring
    rate 34.7 / 39.5 / 39.1; goal rate 38.0 / 42.2 / 42.0: the market is
    right on depth players, the model too pessimistic. A few low bands
    lean the model's way at the close (low PP TOI 31.0 / 35.0 / 29.9),
    within noise (about 350 rows per band, about +/-2.6 points).
  - Top quintiles: model and market agree and both are a little low
    (close, PP TOI Q5: 57.5 / 58.6 / 64.7).
  - Reading: Points 0.5 Unders come from exactly these depth players
    (model P(over) 25-43%), where the model is 4-5 points too low, so many
    Under edges are the model's pessimism. Candidate test: stronger pull of
    low-history players toward the league rate (own rate shrunk by 60
    games instead of 30; the 10-game version was tested and was no better).
- **Shrinkage tested, 2026-11-16** (operator: "Yes, test it").
  `backend/nhl/scripts/research_nhl_points_rate_shrinkage.py` (read-only;
  output `artifacts/analysis/nhl/points_rate_shrinkage_2026-11-16/`; rates
  re-blended from the stored K = 30 values, inversion exact to 1e-16). K = 60
  and K = 120 refits vs production 2f0824cf: holdout -0.13 / +0.22 / 0.00
  and -0.03 / +0.28 / +0.10 x1000; live within noise; depth players barely
  move (morning lowest quintile 34.7% -> 34.5%); qualified Points Unders won
  58.7% (production), 56.5% (K60), 55.9% (K120). Not the cause; no change.
  - The real finding: over all player-games the model is calibrated on
    depth players in every season (lowest scoring-rate fifth, fixed training
    cut-offs: model / actual 18.4 / 18.4 in 2023-24, 18.3 / 18.0, 17.9 /
    18.6, 2026-27 18.3 / 17.1; ice time under 13 min likewise). On the depth
    players the books post a Points line for, the same band scored 39-44%
    against the model's 35-38% and the market's 40-42%. Which depth
    players get a posted line is itself information: the books list the
    ones they expect to matter, and the model's inputs cannot see why.
  - Next candidate: test on 2025-26, where 7 pm ET Points snapshots exist
    (`backend/nhl/exports/odds_history`), whether listed depth players
    outscore the model and unlisted ones do not; if so, a "has a posted
    line" input or a model trained on listed player-games.
- **Listed vs not, 2025-26, 2026-11-16** (operator: "Yes, test it").
  `backend/nhl/scripts/research_nhl_points_listed_players.py` (read-only;
  output `artifacts/analysis/nhl/points_listed_players_2025_2026-11-16/`):
  production 2f0824cf on its 2025-26 holdout frame; listed = any book
  quoted the player's Points in the 7 pm ET snapshot. 124 slates, 35,067
  player-games, 37% listed (1% of the lowest scoring-rate fifth, 82% of the
  top).
  - Not listed (21,990): model 25.9% / actual 26.0%. Listed (13,077): model
    46.8% / actual 49.7%, low in every scoring-rate band (actual minus model
    +2.6 Q1 (87 rows), +6.0 Q2, +2.3 Q3, +1.5 Q4, +4.0 Q5; standard errors
    0.7-2.2) and every ice-time band from 15 minutes up (+1.9 to +3.5).
  - Reading: the model is calibrated on the population it was trained on
    (every player-game) and about 3 points low on the subset the books
    list, which is the only subset that can be bet. Which players are
    listed carries the books' view of who matters tonight. Unders on listed
    players are overstated by about 3 points and Overs understated.
- **Trained on listed player-games, 2026-11-16** (operator: "Train on listed
  players"). `backend/nhl/scripts/research_nhl_points_listed_training.py`
  (read-only; output `artifacts/analysis/nhl/points_listed_training_2026-11-16/`).
  Same recipe; listing exists only from 2025-10.
  - Time split in 2025-26 (fit before 2026-02-01, test listed rows after:
    1,938 rows, 17 slates with snapshots): P(1+) actual 50.4%, production
    46.8, LISTED_EARLY (11,139 listed rows) 52.0, ALL25_EARLY 49.4,
    MIXED_EARLY (two seasons + early listed rows) 47.3. Log loss vs
    production x1000: LISTED_EARLY +7.49 / +2.57 / +0.44, ALL25_EARLY
    +0.73 / -0.36 / +0.38, MIXED_EARLY +0.74 / -1.18 / -0.55 (all span zero).
  - Live 2026-27 (1,744 listed player-games, 14 slates): P(1+) actual 47.4,
    market 47.4, production 45.2, LISTED_2025 48.5, MIXED_2025 46.0. Log
    loss at 0.5: market 0.6535, production 0.6607, LISTED_2025 0.6645,
    MIXED_2025 0.6605. Qualified searches at 1 PM: LISTED_2025 Unders 115
    plays won 54.8% (-2.8%), Overs 149 won 48.3% (-14.5%); production
    Unders 167 won 58.7%, Overs 23 won 65.2%.
  - Training on listed rows fixes the level but, with one season of
    listing (11-13k rows), forecasts worse; mixing the listed rows into the
    full training data barely moves anything. Not adopted.
  - Qualifier check (production, 1 PM, Points Under 0.5): edge 4-10 won
    56.9 vs market 56.4 (174); 7-13 won 43.2 vs 54.1 (88); 10+ won 40.9 vs
    48.0 (44). Raising the Under edge bar selects more model error, so a
    higher threshold does not help. On Points, every edge band tracks the
    market or does worse.
  - Reading: the listing explains the level gap but the books know more
    than the listing; with today's data no Points variant beats the market.
    Revisit when the live season adds listed rows (prices are captured
    daily), and keep Points plays to prices better than the market's
    no-vig number.
  - Newly listed players (operator: "a provision for newly listed players
    needs including"), 2025-26, production 2f0824cf, actual minus model
    P(1+): first listing of the season (414) +3.0 (se 2.4); relisted after
    5+ unlisted games (114) +0.1 (se 4.4); regularly listed (12,549) +2.9
    (se 0.4); not listed (21,990) +0.1. Newly listed players carry the same
    gap as regularly listed ones, not a larger one; any listing-based fix
    must cover them (first listing and relisting), with no separate rule
    needed on this evidence. Caveat: snapshot days are missing on some
    dates, so a few "new" listings may be continuing ones.
  - **Removed 2026-11-16** (operator: keep listed-player training only if it
    has value). It does not: on 2025-26 and live it forecasts worse than
    production, its qualified plays lose, and the listed-player level gap it
    targets is mostly closed by the game total + PP unit inputs (listed
    2025-26 P(1+): production 46.8, PPU+TOTALS 47.3, actual 49.7; live
    two-sided log loss within 0.0004 of the market). Not a pending item.
  - (Superseded) Requirement for any later listed-training retry (operator: "newly
    listed players was directed at training. when a new player is listed
    somehow include in training"): the listed training set grows as the
    season goes, adding each newly listed player's player-games from his
    first listing on (from the daily price captures), rather than a fixed
    list of players. Deferred with the retry itself, since listed-only
    training is not favorable on current data.
- **Listed-player lift tested, 2026-11-16, measurement only** (operator: "try
  next proposed solution"; a calibration layer, route C, not approved for
  use). `backend/nhl/scripts/research_nhl_points_listed_lift.py` (output
  `artifacts/analysis/nhl/points_listed_lift_2026-11-16/`): expected points of
  listed player-games x c, c fitted by Poisson log loss on graded listed
  rows before each test window.
  - 2025-26 split: c = 1.075 (11,139 rows before 2026-02-01); after
    (1,938): P(1+) actual 50.4, production 46.8, lift 49.2; log loss x1000
    -2.46 [-5.19, 0.56] / -2.59 [-5.28, 0.23] / -0.39.
  - Live (c = 1.079 on all 2025-26 listed rows; 1,744 player-games): P(1+)
    actual 47.4, market 47.4, production 45.2, lift 47.7; log loss at 0.5
    market 0.6535, production 0.6607, lift 0.6598; paired -0.88 / -1.87 /
    -0.40 (span zero).
  - Qualified searches at 1 PM: production Unders 167 won 58.7% (+0.9%),
    Overs 23 won 65.2%; lift Unders 87 won 49.4% (-14.9%), Overs 84 won
    47.6% (-15.0%).
  - Reading: the lift fixes the level and forecasts a little better, still
    behind the market, and the plays it qualifies do worse, because the
    remaining disagreements are player-level error the lift cannot see.
    Not proposed for use.
- **PP unit and the game's expected scoring, 2026-11-16** (operator: "bring
  that information into the model's perspective"; both public before the
  first daily run). `backend/nhl/scripts/research_nhl_points_ppunit_game_scoring.py`
  (read-only; output `artifacts/analysis/nhl/points_ppunit_game_scoring_2026-11-16/`).
  PP unit from stored per-player PP TOI (PP1 = top five by PP minutes in the
  team-game): pp1_last_game, pp1_share_last5, pp_rank_last_game. Game
  scoring from public team results (no historical totals stored): team
  goals for and opponent goals against per game over the last 10, and their
  mean. Coverage 98-100%. x1000 vs production 2f0824cf at 0.5 / 1.5 / 2.5:
  - +PPU: holdout -0.33 / -0.44 [-0.78, -0.11] / -0.24 [-0.42, -0.05];
    listed 2025-26 rows -0.32 / -0.81 [-1.56, -0.09] / -0.61 [-1.12, -0.08];
    live -1.14 [-2.15, -0.17] / -0.71 / -0.19. Better everywhere.
  - +GAME (team-results proxy): holdout +0.10 / -0.04 / +0.19, live ~0. No
    gain from the proxy.
  - +BOTH: holdout -0.29 / -0.49 [-0.92, -0.06] / 0.00; live -0.97 / -2.00
    [-3.37, -0.48] / -1.34 [-2.49, -0.01]. Live two-sided Points 0.5 log
    loss: market 0.6535, production 0.6607, PPU 0.6594, GAME 0.6597, BOTH
    0.6571 (about half the gap to the market). Qualified Points Under 0.5 at
    1 PM: BOTH 136 plays won 62.5% vs market 56.7% (+7.5%); production 167
    won 58.7% (+0.9%). Small samples.
  - Reading: PP unit is the first Points input addition that helps on the
    holdout, the listed rows and live. The team-results proxy for expected
    scoring adds nothing on its own; the books' real number is the game
    total. Historical NHL totals are not stored; the Odds API historical
    endpoint would supply them (one pregame snapshot per date, markets h2h +
    totals, US region: about 570 dates for 2023-24..2025-26 at about 20
    credits each, about 11,400 credits). Not fetched; operator decision.
- **Real game totals, 2026-11-16** (operator: "Yes, fetch them").
  `backend/nhl/scripts/fetch_nhl_historical_game_lines.py`: Odds API
  historical snapshot at 14:00 UTC (about the 05:45 PT first run) for every
  2023-24..2025-26 regular-season date, markets h2h + totals, US region; 528
  dates, 10,560 credits, about 78,600 left (daily NHL captures use about 700
  a day). Raw responses and manifest in
  `artifacts/analysis/nhl/game_lines_history_2026-11-16/` (git-ignored).
  `backend/nhl/scripts/research_nhl_points_game_totals.py` (read-only;
  output `artifacts/analysis/nhl/points_game_totals_2026-11-16/`): per game
  the median total and no-vig Over lean, and the no-vig win probability
  across books; 2026-27 from the captured quotes by 06:30 PT. Inputs:
  team_implied_goals (total split by win probability), game_total,
  team_win_p. Coverage 99%. x1000 vs production 2f0824cf:
  - +TOTALS: holdout -0.65 [-1.33, 0.03] / -0.10 / -0.09; live -1.70 /
    -1.69 / -1.11 (span zero).
  - +PPU+TOTALS: holdout -0.80 [-1.52, -0.10] / -0.22 / -0.03; listed
    2025-26 -1.17 / -0.27 / +0.09; live -2.69 [-5.0, 0.19] / -2.38 [-4.34,
    0.22] / -1.55.
  - Live two-sided Points 0.5 log loss: market 0.6535, production 0.6607,
    PPU 0.6594, TOTALS 0.6554, PPU+TOTALS 0.6539: nearly the market.
  - Qualified searches at 1 PM: PPU+TOTALS Unders 114 won 56.1% vs market
    57.6% (-4.3%), Overs 12; TOTALS Unders 136 won 52.9% (-8.2%).
    Production Unders 167 won 58.7% (+0.9%).
  - Reading: the real game total plus PP unit bring the Points model to
    about the market's accuracy, the largest gain of any input tested. A
    model as good as the market disagrees with it less, and the remaining
    disagreements do not win; it is a better forecaster, not yet a source
    of edges. Production use would be route A (input change, 4-week
    shadow) and needs the live path to read the morning totals from the
    captures.


### P2.54 Line and side scan: where the current models beat the price

- Status: **SCANNED 2026-11-15** (operator: "we've visited 2.5 and 3.5 before
  but it doesn't hurt to look again. I don't recall exploring points 1.5").
  Research only; no filter changed.
- Script `backend/nhl/scripts/research_nhl_line_side_edge_scan.py`, output
  `artifacts/analysis/nhl/line_side_edge_scan_2026-11-15/` (git-ignored).
  Current models' own predictions (SOG V2 rescored 2026-10-25..11-14, 21
  slates; Points `c940ae2f` rescored 11-01..11-14, 14 slates), best price at
  the operator's books before the prediction, edge = model % - implied %,
  inside the Fair Odds range (model 57.1-83.3%).
- Positive edge, win % vs implied % (n, per slate): SOG 1.5 Over 64.5 vs 63.9
  (499, 23.8); SOG 1.5 Under 56.2 vs 57.6 (169); **SOG 2.5 Over 66.2 vs 59.2
  (74, 3.5)**; SOG 2.5 Under 62.3 vs 63.7 (244); SOG 3.5 Under 63.4 vs 65.3
  (101); Points 0.5 Over 52.3 vs 62.1 (111); Points 0.5 Under 58.5 vs 60.2
  (390); **Points 1.5 Under 64.0 vs 72.5 (189): no edge**; Points 2.5 Under 4
  rows.
- By edge band, current searches: SOG 1.5 Over 4-6 66.3 vs 62.2 (83), 6-10
  69.0 vs 58.7 (87), 10+ 33.3 vs 57.1 (15); Points 0.5 Under 4-6 60.8 vs 59.0
  (79), 6-10 61.6 vs 57.8 (86), 10+ 30.8 vs 51.3 (26); Points 0.5 Over 4-6
  55.6 vs 59.8 (18), 6-10 60.0 vs 55.3 (10); SOG 1.5 Under 10+ 68.4 vs 55.0
  (19). Other lines: SOG 2.5 Over 6-10 88.2 vs 57.4 (17); SOG 3.5 Under 4-6
  89.5 vs 63.5 (19) but 6-10 35.0 vs 59.4 (20).
- Best price came from Novig on 1,038 of 1,781 positive-edge rows.
- Reading (2-3 weeks; a band of 50-100 bets moves about +/-7 points by
  chance): Points 1.5 Under has no edge. SOG 2.5 Over is the one new line
  where the model beats the price across bands (about 1-2 a slate at Edge
  4+). Points 0.5 Under 6-10 looks like the 4-6 band (an extension would add
  about 6 a slate); 10+ is a loss on both Points Unders and SOG 1.5 Overs.
  For the 11-28 review with more slates; nothing changes before then unless
  the operator chooses.
- SOG outside the Fair Odds range (operator: "any sog improvements outside
  of the current odds filter settings?"; same data, positive edge, win % vs
  implied %): coin-flip band (model 50-57%) SOG 1.5 Over 43.0 vs 50.2 (193),
  1.5 Under 47.1 vs 49.9 (136), 2.5 Over 45.8 vs 49.1 (96): the range's
  -133 floor correctly keeps these out (IMP-034's band). Short favorites
  (model 83%+): SOG 1.5 Over 96.3 vs 83.9 (27), 2.5 Under 90.0 vs 82.9 (20),
  3.5 Under 88.2 vs 88.3 (51). Plus money (model under 50%): 1.5 Under at
  +100 to +150 46.8 vs 43.5 (79), 2.5 Under 55.6 vs 44.0 (27), 2.5 Over at
  +150 or longer 30.9 vs 29.9 (249), 3.5 Over 16.6 vs 20.8 (247). Nothing
  with both volume and a clear margin; the 83%+ Overs at 1.5 are the only
  consistent beat (about 1 a slate, short prices). Plus-money sides keep
  being tracked by the weekly plus-money price view (P2.43).

### P2.49 Hot streaks: players who cleared the line in each of their last 3 games

- Status: **WATCH** from 2026-11-12 (operator: "Yes, add the tag"). Tag in the
  input watch only; no model, search or upload change. Review with ~4 weeks of
  graded tags (about 2026-12-10) before any use beyond the watch; no
  calibration without operator approval.
- Evidence (2026-11-12, `tmp/rotation_check.py` on `tmp/search_band_grade_rows.csv`,
  lines priced at Novig/BetOnline/Kalshi around 11:30 ET): players who cleared
  the line in all of their last 3 games beat the market and the models.
  SOG 1.5 Over (10-26..11-11, current SOG model): 262 player-games, hit 69.5%
  vs market no-vig 60.8% and model 65.6%. Points 0.5 Over (11-01..11-11,
  current Points model): 223, hit 67.3% vs market 57.8% and model 56.3%. Cold
  shooters (0 of last 3, or 3+ misses in a row) fell short of the market by
  about 5-7 points; no "due" effect. The same grading found the Points model's
  Over lean anti-informative overall (leaned Over on 38% of scorers vs 44% of
  non-scorers) and its Over probability low on average (47.9% vs 50.6% hit).
- Implemented: `backend/nhl/input_watch.py` (`season_outcomes`, `hot_streaks`,
  `grade_hot`, `hot_section`), tests in `backend/nhl/tests/test_input_watch.py`
  (`HotStreakTests`); capture contract "Hot streaks in the input watch".
- Open: whether the effect holds prospectively; whether it is role changes the
  models' recent averages lag (compare with the P2.44 role reads).

### P2.48 SOG: players with no NHL history reach the 8rain upload on the formula fallback

- Status: **DONE 2026-11-11** for the 8rain export and the all-candidate
  evaluation (operator: "it doesn't seem right to allow that since we don't use
  that formula for today's predictions"; first deferred the same day). Only
  no-history players fall back: all 38 fallback player-games since 2026-10-25 had 0
  games this season and no prior-season rate.
  `select_raw_sog` drops `formula_fallback` rows from the upload and reports
  `formula_fallback_player_games_excluded`; `production_sog_identity` labels
  them `poisson_baseline/baseline_v1` in the all-candidate evaluation. Tests:
  `test_raw_sog_never_publishes_formula_fallback_rows`,
  `test_formula_fallback_rows_keep_the_formula_identity`.
- Kept: the HGB count grade in the daily summary (`sog_count_hgb_shadow`, which
  the weekly evaluation reads) still counts fallback rows in its wins and
  losses at the formula's probability; it reports them as
  `production_fallback_player_games`. Few settle (6 player-games by
  2026-11-11). Left as is (operator, 2026-11-11: "Leave it").
- Finding: the production SOG model (`NHL_SOG_COUNT_HGB_V1`) needs last-10 TOI
  and a shrunk rate. A player with no NHL games in its history gets the old
  formula's prediction instead (`poisson_source = formula_fallback`,
  `backend/nhl/sog_hgb_count_model.py`), and those rows still go to the 8rain
  upload. From 2026-10-25 to 2026-11-11 that was 38 player-games, 16 players
  (call-ups and depth players such as Mason Shaw, Maveric Lamoureux, Quinton
  Burns), with formula guesses of 0.0-4.0 expected shots. None of their 249
  lines had a book price, so none could show in station searches. Most did not
  play. Scratch: `tmp/sog_fallback_grade.py`.
- Not a rule for injury returns: a player with NHL history but 0 games this
  season (Troy Terry, 2026-11-11) keeps current practice (operator).
- Points was not checked.

### P2.47 NHL.com projected lineups: trial collection

- Status: **TRIAL RUNNING 2026-11-06 to 2026-12-31** (operator 2026-12-01: "keep collecting both through 12-31",
  Daily Faceoff included; resumed 12-01 17:25Z, so the 12-01 5:45 and 8:30 captures are missing; review at 12-31,
  with "does it improve predictions or ROI" as the test; removing losing plays counts, operator 2026-12-01). Earlier: to 11-30, extended from 11-13
  (operator, 2026-11-13: "extend it to the end of november and discuss again
  with months end"); the 11-13 review questions below move to the 11-30
  review. (Original approval, operator: "set up a
  trial test collection"; operator reviewed the NHL.com terms 2026-11-06:
  standard terms, nothing against this use). Read-only; no model or report
  reads it during the trial.
- Why: P2.46 line-combination and matchup tests need tonight's lines, not
  last game's. NHL.com staff and team correspondents publish projected
  lines, pairs, goalies, scratches and injuries daily as article text (no
  API). DailyFaceoff compiles from beat reporters and team sources; not used.
- Built: `backend/nhl/scripts/collect_nhl_projected_lineups.py` (first step,
  `00_projected_lineups_trial`, of each scheduled run from 2026-11-13 so the
  input watch reads that run's lineups; step 4 before; non-blocking; rules and output in the capture
  contract). Tests: `backend/nhl/tests/test_collect_nhl_projected_lineups.py`.
- First observation 2026-11-06 12:20 PT (article modified 11:54 PT): 3 of 3
  slate games, 120 of 120 lineup players matched (119 full name, 1 prefix:
  the article's "Jacob Troub" = Jacob Trouba); tomorrow's games already
  posted (marked by weekday heading). Fixes made while building: the page is
  UTF-8 (non-breaking spaces), and scratch/injury labels and wrapped lists
  arrive as separate text lines.
- Trial questions for 2026-11-13: does every slate game get a lineup before
  the 05:45, 08:30 and 11:30 PT runs; how often names fail to match; how
  often lines change between runs and vs the game's actual lines (shift
  charts); whether G1 matches the actual starter. Then decide: keep (and
  feed P2.46 and the input watch), extend, or drop.
- Added to the 11-13 review (operator, 2026-11-12: "yes, include in
  tomorrows evaluation"): do projected roles explain Over hits the model
  prices below 57%? First look (`tmp/lineup_below57.py`, 11-06..11-11 SOG 1.5
  Over at Novig/BetOnline/Kalshi, latest pregame lineup read per player):
  below 57%, F3/F4 hit 54% vs market 47% (n=56) and D2/D3 61% vs 47% (n=31),
  while F1/F2 hit 47% vs 50% (n=100); at 57%+, F3 hit 43% vs 59% (n=21).
  Too small to act on. The review also covers: the article usually posts
  10:30 AM-2:30 PM ET, often after the operator's morning plays; captures
  hold lines and pairs only, no power-play units (PP time drives shot-volume
  differences most); whether the actual PP unit (shift charts or official
  PP TOI) adds to the projected line. Link to bet timing (operator,
  2026-11-12): P2.28 found price timing small at sportsbooks but prediction
  markets (Novig, Kalshi) better on the model's side later in the day
  (SOG about -0.6pp midday, -1.4pp late). If projected roles carry signal, a
  later bet gets both the lineup and the better Novig price; test whether
  plays filtered by the posted lineup beat the same plays taken at the
  morning run.
- Parser fix (2026-11-12, operator: "fix the labeling"). Carolina vs Seattle
  (Global Series, Helsinki, noon ET) was headed "HURRICANES (14-3-2) vs.
  KRAKEN (9-6-1)": the 11-11 14:34 ET capture filed both teams under
  Nashville at Anaheim, and the 11-12 08:49 and 11:34 ET captures (the
  article then listed only this game) parsed nothing. "JETS (8-8-3) AT STARS
  (10-5-2)" also failed, filing Winnipeg at Dallas under Buffalo at Chicago
  at 14:34 ET. Fixed: "at" in any case or "vs."; a weekday heading or status
  report closes the game. Re-parsing every saved page changes only those
  five captures. Saved `lineups.csv` files are not rewritten; the review
  re-parses `page.html`. Still open for the review: an early-morning capture
  can read the previous day's article (11-08 08:49 ET held 11-07's Chicago at
  Carolina as "TODAY", off the slate so not used); check `dateModified`
  against the slate date before using a capture.
- Linemate turn test for the 11-13 review (operator, 2026-11-12: "it was
  his teammates turn today"). Carolina vs Seattle: projected F3 Hall
  (model 47%) 3 SOG, Jankowski (48%) 2, Jarvis (74%, the play) 1. Question:
  within a projected line, when linemates out-shoot their model expectation,
  does the player shoot below his (shots shared out), or are linemates'
  results independent of his? Test on 11-06..11-12 projected F1-F4 lines
  with official SOG: correlation of each player's SOG minus model expected
  SOG with his linemates' combined residual, against a shuffled-line
  baseline. A negative link supports "turns"; none or positive (lines hot
  together) means the misses are chance.
- Defect, fixed 2026-11-17 (operator: "Yes, fix it"): a misspelled last name read a dressed
  regular as out. The 11-17 19:30Z article listed "David Pastrnl" (BOS F1)
  and "Michael Eyssiont" (BOS F2); both stayed UNMATCHED, and
  `input_watch.regulars_out` (ID match or exact last name) reported
  Pastrnak "not in lineup" against the BOS moneyline favorite. Prefix
  matching (the "Jacob Troub" case) does not cover a wrong letter. Fix:
  `match_names` adds `NEAR_SPELLING` (same team, same first name, last name
  of 5+ letters within 2 edits, unique). `regulars_out` re-matches with it,
  so the next watch run reads Pastrnak as dressed. Re-matching every saved
  capture's unmatched names finds five, all correct: Pastrnak, Eyssimont,
  Siegenthaler ("Seigenthaler"), Hague ("Hauge"), Robertson ("Roberson");
  no false matches. Saved `lineups.csv` files are not rewritten.
- Lineup-watch additions, 2026-11-21 (operator chose all four of: line changes
  vs last game, status report tagged, injury type and length, later capture;
  proposed 2026-11-18 after Larkin's suspension sat unread on the saved
  pages). Built watch-only inside the trial; rules in the capture contract
  ("Lineup-watch additions"). `collect_nhl_projected_lineups.py`:
  `status_reports`, `tag_status`, `status_reports.csv` per capture;
  `input_watch.py`: `line_changes`, `news_section`, report "Lineup news" and
  two Highlights lines; `run_nhl_late_lineup_watch.py` +
  `com.proppadia.nhl.late-lineup-watch` (14:30 local; the operator installs
  with `bin/nhl_install_schedule.sh`). First run 2026-11-21: 13 of 14 games
  with a status report; 151 line changes (projected lines shuffle a lot,
  e.g. Chicago juggled every line), so the Highlights list only players with
  a market tonight. Tags read correctly on review (Malkin day to day and out,
  Robertson injured reserve with a two-week timeline, Hayes recalled,
  Lindgren starts, Wallinder game-time decision); known limit: a sentence
  naming two players tags both. Tests: 3 parser/tag tests, 2 watch tests
  (line changes; late watches kept out of grading). For the 11-30 review:
  grade plays on players with a line move or a tag (and their linemates)
  against the market, as the removal candidates are graded.

- **Month-end review, 2026-12-01 (measured; operator: keep both to 12-31).** Collection stopped by itself: `TRIAL_END` 2026-11-30 made the
  12-01 5:45 and 8:30 runs skip, so the watch and the out marks had Daily Faceoff only. Scratch `tmp/p247/` (pages re-parsed).
  - Teams with a lineup by run: 5:45 27%, 8:30 24%, 11:30 85%, 14:30 99%. Unmatched names 52 of 13,023 (0.4%). 25 early captures
    read the previous day's article (24 of them at 5:45 and 8:30). Units unchanged from 11:30 to 14:30: 99.9% (2,503).
  - First goalie listed started: 5:45 42% (19), 8:30 80% (78), 11:30 92% (289), 14:30 90% (151).
  - Against the starting lineup (shift charts, 315 team-games), last capture vs the previous game: linemates together 82.5% vs 71.4%
    (+11.1, se 1.2), right unit 50.7 vs 41.3, dressed 97.8 vs 94.5. Daily Faceoff (11-22 on, 124): linemates 81.2 vs NHL.com 79.1.
  - Projected role against the market, SOG 1.5: F1 +4.9 (se 2.4, 464), F3 -6.3 (3.8, 298); Points 0.5: D2 -9.0 (4.7), D3 -9.8 (4.2).
    Thirteen-plus cuts, about 2 se at most; leads, not findings. Below 57% the 11-06..11-11 pattern (bottom units beat the market) did not repeat:
    V2 bottom -3.3 (2.9), top +3.3 (2.0).
  - Line moves (11-21 on): up SOG +3.8 (5.1, 105), down -6.3 (4.8, 91); Points up +3.4, down -8.5 (7.0): direction as expected, not
    beyond noise. Status-report tags: nothing. The linemate turn test and the bet-timing test were not run.
  - Out marks, players with a two-sided line (11-22 on, players still priced at the day's last run, so early rates overstate "played"):
    listed OUT and played: 5:45 9 of 13, 8:30 7 of 8 (10 listed by Daily Faceoff alone, 7 played), 11:30 2 of 14, 14:30 2 of 22. DOUBTFUL: 8:30 9 of 14, 11:30 2 of 16, 14:30 2 of 12.
    The 2% and 16% in P2.71 are for all listed players and do not carry to priced ones. With NHL.com the 14:30 OUT list catches
    22 priced players against 8 from Daily Faceoff alone.

- Use case, 2026-12-01 (operator: worthwhile "if that data is used for something that affects predictions"). No production model reads
  either lineup source. NHL.com feeds no model arm; it feeds the input watch and the out marks. Daily Faceoff feeds one shadow,
  `SOG_CARD_TOT`, which is worse than V2 live (11-23..11-30, 7 slates; retrospective 11-23 and 11-24 included): SOG 1.5 all rows +2.7 x1000 (se 1.4,
  2,082), two-sided +3.5 (1.9, 889); 2.5 two-sided +7.5 (1.8, 656); against the same inputs without the card (`SOG_TOT_PPU`) two-sided
  +4.9 (1.75). Its 5+ point differences won 53.8% priced at 56.9% (340); V2 56.6% at 55.3% (348). The past-season gain
  (about -3 with the actual starting card) has not carried to projected lineups. Cause not tested. Points has no lineup arm yet.

### P2.46 Points: tests to close the role-change gap with the market

- Status: **IN PROGRESS — tests 1-3 run 2026-11-06** (operator 2026-11-06:
  "add points tests to the backlog"; then "historical tests first"). Research only; no model change, and no calibration layer
  (operator preference: find causes and fix inputs). Any candidate goes
  through the existing promotion gate and operator approval.
- Why: on role-change players the market beats the current Points model
  (P2.44: 5+ point gaps, log loss model 0.673 vs market 0.651), while the SOG
  model, which reads recent TOI and per-60 rates, beats the market (0.595 vs
  0.625). The Points model sees recent TOI and PP TOI, but its main input
  (`own_rate_k30`) counts last season's games per game played, so a usage
  change does not move the scoring rate.
- Already tested (do not repeat as-is): previous-game top-two linemates
  scored by their own rate, top-linemate TOI share, and team PP share, on top
  of HGB+OWN_k30: no gain on the full 2025 holdout (P2.39, 2026-11-01).
  Opponent defence and goalie, league level, late-game and market win
  probability: noise-level (P2.39).
- Tests, each against the current production model, scored on the full
  holdout, on role-change players (P2.44 reads), and on two-sided lines
  against the market's no-vig price:
  1. Per-minute own rate: last season's points per 60 (even strength and PP
     separately if the data allow) times this season's recent TOI and PP
     TOI, in place of or beside `own_rate_k30`.
  2. Linemates on role-change players only: the P2.39 linemate inputs
     re-scored on the subset where the full-holdout average may hide them;
     plus "new linemates" (top partners differ from last season's).
  3. Line combinations as a repeating unit: the player's line over its last
     N games together (stability, the line's combined scoring rate), and
     power-play unit 1 vs 2 from shift overlap during PP time.
  4. Line matchups: which opposing line the player's line faces most
     (shift overlap), using the home team's last change; the opposing
     line's goals against per 60.
     - Home matching (added 2026-11-13, operator: "Yes, add it"): first ask
       whether road teams' top lines miss their projected shots and points
       more than home teams' top lines (home last change lets the home coach
       put his checking line on them). Example, STL at UTA 2026-11-12
       (game 2026020307, shift chart): STL's top line (Thomas, Holloway,
       Snuggerud) led ES time (15.7 min) but faced Trocheck's line 73% of it,
       on-ice ES shots 2 for, 8 against, zone starts 3 O / 1 N / 5 D;
       Holloway 1 SOG on our Over. The second line split its matchups, took
       7 ES shots for and 9 SOG combined. One game; Utah's lines were
       reshuffled by injuries. Applies to the SOG model as well as Points.
       Scheduled (operator, 2026-11-13: "Yes, next week"): build the week
       of 2026-11-16 on past seasons, result ready for the 11-28 weekly
       review. First version: home vs road top-line comparison only. First
       step: check which seasons' shift charts are already stored; size
       any missing pull for the operator before fetching.
  5. Market totals (captured from 2026-11-01): team implied goals as a
     scoring environment input.
     - **First version run 2026-11-16** (operator: "Line matchups next").
       `backend/nhl/scripts/research_nhl_line_matchups.py` (read-only;
       output `artifacts/analysis/nhl/line_matchups_2026-11-16/`), season
       2025-26 with complete shift charts. Pregame units from last-10 TOI
       within each team-game (F1-3 top line, F4-6, F7-9, F10+; D1-2 top
       pair, D3-4, D5+).
       - Points vs production 2f0824cf (P(1+) actual minus model, se about
         0.8-1.0): top line home +1.5, road +2.6; top D pair home +1.0,
         road +3.8; expected-points ratio road 1.06 (top line) and 1.13
         (top pair) vs home 1.02. Road top players do not fall short; the
         model's home/road effect is too strong for them.
       - Shots on goal vs the player's own last-10 rate x TOI: top line
         home 1.008, road 0.950; other road units 0.97-0.99, home
         1.00-1.04. Road top lines take about 5% fewer shots than their
         rate, 2-3 points more than other road units.
       - Who faced whom (1,286 games, all strengths): the road top line
         spends 68.4% of its time against the home top D pair, the home top
         line 65.8% against the road top pair; forward matchups equal (63.4
         vs 63.6%). Most-faced opposing forward unit: F4-6 50%, F1-3 36%,
         F7-9 14% for both sides; repeat rate vs the team's previous game
         39%, about what the base rates give, so the top line's opponent
         rank is not predictable game to game at this level.
       - Reading: the last change shows up as a modest shift of the home
         top D pair onto the visitors' top line and about 5% fewer shots for
         road top lines; Points shows no road penalty beyond what the model
         already applies (it over-applies it). Next: test the road-top-line
         shot effect against the SOG model's own predictions, and opponent
         line identity (not rank) with matchup history between the two
         teams' coaches.
     - **Road top line vs the SOG model, 2026-11-16** (operator: "Yes, test
       it"). `backend/nhl/scripts/research_nhl_sog_road_top_line.py`
       (read-only; output `artifacts/analysis/nhl/sog_road_top_line_2026-11-16/`).
       V2 recipe fitted before 2026-01-01, scored on 2026-01..04 (24,215
       rows); live V2 predictions 10-25..11-14 (5,208). Actual / predicted
       SOG, road top line: holdout 2.355 / 2.332 (ratio 1.010, Over 1.5
       gap -0.2, se 1.1); live 2.420 / 2.423 (0.999, +0.8, se 2.2). Home
       top line 1.021 and 1.012. No unit shows a consistent home/road miss
       across holdout and live (largest live gap road F4-6 -5.4, se 2.4,
       holdout +1.6). Live SOG 1.5 Over qualified: road top line 23 plays
       won 56.5% vs market 56.2%, home 20 won 55.0% vs 55.5%.
       - Reading: the SOG model already carries the road top line's lower
         shot rate (is_home and its rate inputs), so the last-change effect
         is priced in. Rank-level matchups add nothing to SOG; any further
         gain would have to come from specific line identity.
- Results, tests 1-3 (2026-11-06, operator: "historical tests first";
  `backend/nhl/scripts/research_nhl_points_role_change_tests.py`, output
  `artifacts/analysis/nhl/points_hgb_pp_corrected_refit/role_change_tests_2026-11-06/`,
  research login, read-only). Each candidate is a goals + assists pair on the
  production recipe, trained on 2023-24 and 2024-25 (90,486 rows), scored
  against the current production artifact. Paired log loss x1000, negative =
  better than production, 95% intervals.
  - 2026 two-sided lines (cached 2026-10-16 to 10-31, 4,057 line rows;
    retrospective features): role-change rows (1,173): PER_MINUTE_ADD -3.79
    [-6.93, -0.62], PER_MINUTE_REPLACE -4.96 [-9.11, -1.56], market -4.49
    [-13.58, 3.39]; role up (664): ADD -4.25 [-8.55, 0.06], REPLACE -5.20
    [-10.24, -0.91], market -7.14. No role change (2,884): ADD +0.16, REPLACE
    +2.99 [-1.87, 8.47]. All rows: ADD -0.98 [-2.74, 1.0], market -5.90.
    The per-minute rate recovers most of the market's lead on role-change
    players; ADD leaves the rest unchanged, REPLACE does not.
  - 2025 holdout (47,023 rows; 13,661 role-change): all effects within about
    0.5 x1000 and every interval includes zero (ADD role change 0.5: -0.52
    [-1.4, 0.41]). The gain shows in the early 2026 season, not across a
    full past season; likely because the per-game rate leans on last
    season most when this season has few games (unchecked: rerun the
    holdout split by games played).
  - MATES (with "new linemates") and LINE (games in a row with the same
    linemates): no gain anywhere; LINE slightly worse on 2026 (+1.04 [0.16,
    2.02]). Linemate and line-stability ideas are closed as tested.
  - Caveats: 2022-23 has no stored TOI, so 54% of training rows estimate
    last season's minutes from games played (their per-minute rate equals
    the per-game rate); the 2026 rows are the 11-01 research cache, not live
    captures.
  - Next: (a) holdout split by games played; (c) test 4, line matchups,
    needs on-ice goals by line (shift charts plus play-by-play goals), not
    built yet; (d) test 5, market totals.
- **Shadow RETIRED 2026-11-16** (operator: "retire the per minute shadow"):
  frozen on PP TOI from before the P2.45 correction, and per-minute rates add
  nothing once shots are relative or PP unit is in. Step
  `05_points_per_minute_shadow` removed from `run_nhl_scheduled_daily.py`;
  captures and grades kept (`grade_nhl_points_per_minute_shadow.py` still
  reads them).
- Shadow started 2026-11-06 (operator: "Yes, start shadow"): PER_MINUTE_ADD
  frozen (`freeze_nhl_points_per_minute_shadow.py`, live-path parity passed:
  goal/assist rates within 2.5e-5, points rate within 0.08%), scored on every
  Points capture by step 5 of the scheduled runs; rules in the capture
  contract ("Points per-minute shadow"). Production unchanged.
  - First grading, 2026-11-01 to 11-05 (captures scored after the fact from
    their own point-in-time inputs; 5 slates;
    `grade_nhl_points_per_minute_shadow.py`), log loss x1000 vs production,
    negative = better: two-sided role change, all lines (511): shadow -3.87,
    market -10.44; Points 0.5 (245): shadow -2.12, market -12.30; two-sided
    no role change (1,122): shadow +0.61, market -7.15; all rows (3,333):
    shadow -0.31. Live, the shadow closes about a third of the market's lead
    on role-change players (the October research cache showed most of it).
  - Grade weekly with the current production model only; decide after at
    least 3-4 weeks whether to propose promotion (route and gate in
    `docs/nhl/model_promotion_rules.md`), keep watching, or drop.
- **Per-minute on the corrected recipe, 2026-11-16** (operator: "proceed with
  Points ice-time and role work"; after P2.56 found the market right on big
  Points Unders for low-TOI, low-shot and role-changed players).
  `backend/nhl/scripts/research_nhl_points_per_minute_corrected.py`
  (read-only; output `artifacts/analysis/nhl/points_per_minute_corrected_2026-11-16/`).
  BASE = c940ae2f recipe refit on the P2.53 corrected frame (reproduces
  production exactly, max diff 0.0); ADD = BASE + per-minute rates (test 1).
  Paired log loss x1000, ADD minus BASE/production, negative = better:
  - 2025 holdout (47,023): every group within +/-1 and spans zero, role
    change -0.34/-0.15/+0.18 at 0.5/1.5/2.5. Open step (a), games played:
    0-4 games +0.27/+0.25/-0.29, 5-9 -0.14/+0.33/-0.35, 10-19 +0.51/+0.76/+0.50,
    20+ -0.09/-0.44/+0.03: no early-season gain in a past season either.
  - Live 11-01..11-15 (3,573, latest pregame capture, corrected PP, the live
    shadow's own per-minute inputs, official outcomes): all ~0; role up
    -1.26/-4.11/-3.30 (2.5: -4.95 to -1.30); role down ~0.
  - Two-sided lines vs market (4,912 line rows), log loss: market 0.5000,
    production 0.5050, ADD 0.5050; role change market 0.5069, ADD 0.5120,
    production 0.5145 (ADD closes about a third, as the shadow grading showed).
  - P2.56 biggest Points disagreements on these dates (139, nearly all
    Unders): won 60.4%, market 61.4%, production 73.6%, ADD 72.7%. The
    per-minute rate does not fix them.
  - Level: production underpredicts points, holdout 0.444 vs actual 0.460,
    live 0.453 vs 0.470, most at 17+ minutes (live 20+: 0.639 vs 0.677) and
    on role-up players (live 0.501 vs 0.573); low TOI (<13) is overpredicted
    live (0.235 vs 0.214). Training seasons score 0.458 / 0.449 per
    player-game, holdout 0.460, so the season level explains under half.
    Underpredicted points make Unders look stronger than they are.
  - Reading: per-minute rates are a small live gain on role-up players only;
    the running shadow is fitted on pre-correction PP data. Next for the
    ice-time work: why expected points do not rise enough with minutes
    (17+ minutes and role up), as an input or structure fix, not calibration.
- **Why expected points do not rise enough with minutes, 2026-11-16**
  (operator: "Yes, test it"). `backend/nhl/scripts/research_nhl_points_minutes_scaling.py`
  (read-only; output `artifacts/analysis/nhl/points_minutes_scaling_2026-11-16/`),
  same corrected training frame; BASE reproduces c940ae2f exactly.
  - Not the learner: production's own training fit is compressed at the
    extremes (lowest predicted tenth 0.159 vs 0.120 actual, highest 1.015 vs
    1.064), but 300 rounds or 31 leaves are worse everywhere (holdout +0.6 to
    +5 x1000). Not the 30-game shrinkage: 10 games changes little.
  - Out of sample the shape is close (holdout slope 1.02); the level is low:
    holdout 0.444 vs 0.460, about 3.5% in nearly every predicted tenth and
    10% for 23+ minutes (0.631 vs 0.700).
  - Cause found: shot-volume inputs fell season over season while scoring
    did not. SOG per 60 (last 10) 6.14 / 5.72 / 5.63 / 5.60 and team shots
    per game 29.95 / 28.01 / 27.43 / 27.51 for 2023-24 / 2024-25 / 2025-26 /
    2026-27; points per player-game 0.458 / 0.449 / 0.460 / 0.470. The model
    reads fewer shots as fewer points.
  - REL (the three shot inputs divided by the league mean of earlier slates
    this season): holdout -0.26 / -0.34 [-0.66, -0.01] / -0.15 x1000; live
    -0.10 / -1.00 [-2.0, -0.16] / -0.31; live role up -1.40 / -4.20
    [-6.84, -1.59] / -3.63 [-6.34, -0.74]. Two-sided vs market log loss:
    BASE 0.5050, REL 0.5037, market 0.5000 (role change 0.5145 / 0.5111 /
    0.5069). It barely lifts the level (holdout 0.4456).
  - REL_LEVEL (measurement only; a level adjustment needs operator approval):
    REL x league points per player-game on earlier slates this season / the
    training mean. Level 0.4499 holdout, 0.4582 live (actual 0.4602 /
    0.4702); log loss vs REL within 0.3 x1000. Two training seasons cannot
    teach the model a league scoring level, and the season level explains
    only part of the shortfall; the rest is open.
  - Reading: REL is a small real gain (a fix to an input, not calibration)
    and the strongest on promoted players; it does not close the gap to
    the market. Candidate for the next Points refit together with the
    per-minute rates; the remaining level gap stays open.
- **Candidate built, 2026-11-16** (operator: "Yes, build it"):
  `backend/nhl/scripts/research_nhl_points_rel_per_minute_candidate.py`
  (read-only; output `artifacts/analysis/nhl/points_rel_per_minute_candidate_2026-11-16/`,
  artifacts `points_rel_candidate.joblib` and `points_rel_per_minute_candidate.joblib`,
  fit reproducible). x1000 vs production, negative = better:
  - REL alone: holdout -0.26 / -0.34 / -0.15; live -0.10 / -1.00 / -0.31;
    two-sided log loss 0.5037 (production 0.5050, market 0.5000).
  - REL_ADD (relative shots + per-minute): holdout -0.16 / -0.37 / -0.06;
    live -0.41 / -0.13 / -0.16, role up 2.5 -4.56 [-7.84, -0.74], role down
    worse (+2.03 / +1.26 / +0.76); two-sided 0.5042. The two fixes do not
    add up; per-minute adds noise once shots are relative.
  - Biggest Points disagreements (139): won 60.4%, market 61.4%,
    production 73.6%, REL 73.5%, REL_ADD 72.7%: neither fixes them.
  - Reading: REL is the better candidate, a small real input fix (about a
    quarter of the gap to the market on two-sided lines). Not ready for
    production on its own evidence; a shadow (route A) would need operator
    approval and a live path for the relative inputs (league shot means
    of earlier slates).
- **Replacing raw shots per 60, 2026-11-16** (operator: "Yes, test them";
  no earlier test had replaced `d10_sog_per60` in Points; shot quality was
  listed above as untested). `backend/nhl/scripts/research_nhl_points_onice_xg.py`
  (read-only; output `artifacts/analysis/nhl/points_onice_xg_2026-11-16/`).
  Stored official play-by-play 2023-24..2025-26 (3,842 games) and shift
  charts (3,525 games: 2023-24 all, 2024-25 1,230, 2025-26 1,036 from
  `nhl.shiftcharts_shifts`). xG: logistic regression on 2023-24 unblocked
  attempts (distance, angle, shot type, strength, rebound; empty net out),
  unchanged after: goals vs xG 7,639 / 7,633 (2023-24), 6,918 / 6,981,
  7,501 / 8,016. Inputs: ixg_d10_per60 and onice_gf_d10_per60 (strict prior,
  last 10 games with data, 120 days), shooting % over the last 82 games
  shrunk to the league by 100 shots.
  - Season means: SOG per 60 6.14 / 5.72 / 5.63, ixG per 60 0.605 / 0.585 /
    0.627 (no downward drift), on-ice GF per 60 2.96 / 2.88 / 2.92.
  - 2025 holdout vs production, x1000 at 0.5 / 1.5 / 2.5:
    REPLACE_XG (sog slot -> ixG) -0.64 [-1.02, -0.25] / -0.52 [-0.85, -0.20] /
    -0.24 [-0.45, -0.02]; ADD_XG (+ ixG, shooting %) -0.53 / -0.52 / -0.39
    (all exclude zero); ADD_ONICE -0.19 / -0.26 / -0.17; ADD_ALL -0.72
    [-1.09, -0.37] / -0.75 [-1.07, -0.42] / -0.23; REPLACE_ALL -0.40 / -0.47
    / -0.20. Gains hold at 20+ minutes (ADD_ALL -1.14 / -1.36 / -0.29) and
    early season (0-4 games -0.84 / -1.32). For comparison REL (relative
    shots) was -0.26 / -0.34 / -0.15.
  - Level barely moves (ADD_ALL 0.447 vs actual 0.460).
  - Reading: shot quality is a clearly better input than raw shot volume
    (2-3 times REL's gain, every interval below zero at 0.5 and 1.5);
    on-ice goals for adds little on its own.
  - Live (operator "Yes, fetch it": 330 games of 2026-27 play-by-play
    through 11-15 fetched, all final, manifest `pbp_2026_manifest.json`;
    same xG fit). 3,573 player-games 11-01..11-15, x1000 vs production:
    REPLACE_XG +0.31 [-1.02, 1.40] / -0.54 [-2.0, 0.54] / -0.26; ADD_XG
    -0.43 / -0.40 / -0.03; ADD_ALL +0.20 / -0.21 / +0.14 (all span zero);
    REPLACE_XG on role-up players -3.22 / -2.19 / -2.61. Two-sided vs market:
    production 0.5050, REPLACE_XG 0.5049, ADD_XG 0.5050, market 0.5000.
    Biggest Points disagreements (139): production 73.6%, xG versions
    73.1-73.5%, market 61.4%, won 60.4%.
  - **2025-26 completed, 2026-11-16** (operator: "adjust 2025 to full season
    instead of a sample season"): the 2025-26 season had play-by-play for
    1,300 and shift charts for 1,036 of 1,312 games; the missing 12 and 276
    were fetched (public endpoints, no database writes; files under the
    output's `pbp_2025_missing/`, `shifts_2025_missing/`, manifest
    `fill_2025_manifest.json`). 2025-26 is now complete (goals 7,578, xG
    8,081). Rerun on the full 2025 holdout, x1000 at 0.5 / 1.5 / 2.5:
    REPLACE_XG -0.70 [-1.08, -0.31] / -0.48 [-0.82, -0.16] / -0.22; ADD_XG
    -0.73 [-1.14, -0.33] / -0.63 [-0.98, -0.28] / -0.26 [-0.48, -0.06];
    ADD_ONICE -0.18 / -0.33 / -0.17; ADD_ALL -0.42 / -0.49 / -0.29;
    REPLACE_ALL -0.61 / -0.74 / -0.22. Live unchanged in substance (every
    interval spans zero; two-sided log loss 0.5047-0.5057 vs production
    0.5050, market 0.5000). ADD_XG is now the best version. The training
    season 2024-25 still lacks play-by-play for 82 games and shift charts
    for 135.
  - **2024-25 filled and a defect fixed, 2026-11-16** (operator: "Yes, fill
    2024-25"): 82 play-by-play and 135 shift charts requested, all answered;
    57 shift charts are empty at the source, so 2024-25 has play-by-play for
    all 1,312 games and shift charts for 1,255 (manifest
    `fill_2024_manifest.json`). The 82 games are also missing from the stored
    player-game logs (the open 3,471-row item), so they cannot enter the
    training frame or the rolling inputs until those rows exist. Defect fixed
    in the builder: a game with play-by-play but no shift chart dropped the
    player's xG with his on-ice values (now kept; on-ice per 60 uses only
    games with a shift chart). Final numbers (supersede the two runs above),
    x1000 at 0.5 / 1.5 / 2.5:
    - Holdout: REPLACE_XG -0.56 [-0.94, -0.17] / -0.58 [-0.93, -0.24] /
      -0.25 [-0.48, -0.02]; ADD_XG -0.65 [-1.03, -0.25] / -0.58 [-0.93,
      -0.23] / -0.26 [-0.51, -0.00]; REPLACE_ALL -0.60 / -0.68 / -0.11;
      ADD_ALL -0.34 / -0.47 / -0.14; ADD_ONICE -0.07 / -0.27 / -0.08.
    - Live: every interval spans zero (REPLACE_XG -0.23 / -0.18 / -0.12);
      two-sided log loss REPLACE_XG 0.5049, production 0.5050, market 0.5000;
      role change REPLACE_XG 0.5119 vs production 0.5145.
  - Reading: the holdout gain (about 0.6 x1000) is smaller than live noise
    at 15 slates (intervals about +/-1.2), so live neither confirms nor
    contradicts it. xG is the best-supported Points input change so far;
    it does not close the gap to the market or fix the big Unders. A shadow
    would need a daily play-by-play pull and the xG computation in the live
    path (operator decision).
- **Refit candidates on the rebuilt frames, 2026-11-16**
  (`backend/nhl/scripts/research_nhl_points_refit_candidates.py`, read-only;
  output `artifacts/analysis/nhl/points_refit_candidates_2026-11-16/`).
  x1000 vs production c940ae2f at 0.5 / 1.5 / 2.5:
  - ROUTE_B_2S (production recipe, 2023-24 + 2024-25 with Utah; the
    data-correction refit; reproducible): holdout -0.21 / -0.32 [-0.61,
    -0.02] / -0.11, 20+ min -0.56 / -1.05 [-1.75, -0.35] / -0.52; live
    +0.31 / -0.11 / +0.18 (all span zero); two-sided 0.5050 (= production).
  - XG_REL_2S (+ ixG and shooting %, relative shot inputs): holdout -0.74
    [-1.21, -0.25] / -0.49 [-0.93, -0.05] / -0.14, 20+ min -1.32 [-2.46,
    -0.17]; live +0.29 / -0.49 / +0.13; two-sided 0.5044.
  - ROUTE_B_3S (recipe on 2023-24..2025-26, no holdout left): live +0.44 /
    -0.67 / -0.18; two-sided 0.5042.
  - XG_REL_3S: live +0.13 / -1.18 [-2.84, 0.13] / -0.81 [-2.06, 0.27];
    two-sided 0.5037 (market 0.5000), role change 0.5135 vs 0.5145.
  - Level (live actual 0.470): production 0.453, ROUTE_B_2S 0.453,
    XG_REL_2S 0.457, ROUTE_B_3S 0.459, XG_REL_3S 0.462. Three seasons close
    about 40% of the level gap. Biggest Points disagreements (139): won
    60.4%, market 61.4%, production 73.6%, XG_REL_3S 72.2%.
  - Reading: ROUTE_B_2S is the same-recipe refit on corrected data (route
    B: holdout better, live no worse). The xG/relative and three-season
    versions are input and scope changes; on live data they lead but every
    interval spans zero at 15 slates.
- **Promoted 2026-11-16** (operator: "Yes, replace it"; route B, data
  correction): ROUTE_B_2S frozen as `2f0824cf…`
  (`freeze_nhl_points_goals_assists.py --utah-2024`,
  `production_2026-11-16_utah_2024/`, artifact SHA-256 `418ddd39…`); holdout
  vs c940ae2f -0.21 / -0.32 [-0.61, -0.02] / -0.11; reproducible; feature
  ranges regenerated; routine-integration evidence refreshed; one-step
  rollback `CONTRACT_PATH = PP_STATS_API_CONTRACT_PATH`. First slate
  2026-11-16 via a manual run at 13:35 PT (operator: "we can run manually at
  any time and frequency"), before every game.
  Run `20261116T213503Z_867eff3f` READY, every step exit 0. Live parity on
  its capture (109 rows): stored predictions equal the new artifact, 0
  invalid, 0 ladder crossings, 1 side flip at 0.5 (0.490 to 0.505), none at
  1.5; mean expected points 0.3845 vs 0.3847 for c940ae2f, largest change
  0.129. Model files are git-ignored like earlier artifacts; committing them
  needs the operator's authorization (`git add -f`).
- Data on hand: shift charts (`nhl.shiftcharts_shifts`, retained 2023-24
  charts), play-by-play 2023-25, PP TOI (see P2.45 on the 2026 level shift).
  Pregame line combinations: NHL.com projected lineups in trial from
  2026-11-06 (P2.47); until it is kept, tests use the last game's lines as
  the proxy (the market sees morning-skate lines).

### P2.45 League power-play time per skater ~31% higher in 2026 data

- Status: **REPAIRED 2026-11-15: 90,531 stored PP TOI values 2023-10..2026-11-14
  set to the NHL stats API `ppTimeOnIce` (source of record, operator "Yes,
  use stats API"; scope "All seasons"). Open: daily-fill switch, missing
  stored rows, refits** (found 2026-11-06 while building P2.44). 2026-11-15: leading cause of the live SOG Over 1.5 gap
  IMP-034/035 (P2.50 step 1: light-PP players overpredicted, heavy-PP
  players underpredicted, holdout flat).
- Evidence (read-only, `nhl.skater_game_logs_raw`, regular season): mean PP
  TOI per skater-game 1.17 (2024-25), 1.16 (2025-26), 1.52 (2026-27 to
  11-05); PP skater-minutes per team-game 21.0, 19.8, 27.3; p90 3.40, 3.40,
  4.18. Total TOI per skater-game is flat (16.53, 16.54, 16.50).
- Open question: more power plays this season, or a change in how 2026 PP
  time is sourced or filled (see the 2026-10-24 PP TOI backfill and
  verified-zero fill above). It matters beyond the watch: PP TOI is a Points
  and SOG model input trained on earlier seasons (the input watch already
  reports many PP TOI values outside the SOG training range).
- Next: compare 2026 team PP opportunities and PP minutes from an official
  source with the stored values for a sample of games.
- **Checked 2026-11-15** (operator "Yes, check PP data"; read-only, research
  identity; scratch `tmp/pp_check/`). Official source: NHL stats REST
  `api.nhle.com/stats/rest/en/skater/timeonice?isGame=true` (`ppTimeOnIce`
  per player-game; queried one date at a time, `limit=-1`, since results cap
  at 10,000) and `team/powerplay` for team totals. The gamecenter boxscore no
  longer carries per-player PP time, but this endpoint does.
  - Real PP time is flat. Official PP minutes per team-game through 11-14:
    5.02 (2024-25), 5.12 (2025-26), 5.05 (2026-27); opportunities 3.06 /
    3.12 / 3.15. Full seasons 4.48 and 4.74. The "31% higher" came from
    comparing the stored early-2026 window with full prior seasons whose
    stored values are low (below), not from more power plays.
  - Stored vs official per skater-game (mean stored / official; ratio for
    official PP players by official band 0-1 / 1-2 / 2-3 / 3+ min):
    | Window | Rows | Official | Stored | 0-1 | 1-2 | 2-3 | 3+ | Credited, official 0 |
    |---|---:|---:|---:|---:|---:|---:|---:|---:|
    | 2024-10 | 5,975 | 1.441 | 1.361 | 1.46 | 0.96 | 0.94 | 0.85 | 554 (396 NULL) |
    | 2025-02 | 4,392 | 1.197 | 1.225 | 1.39 | 1.01 | 1.00 | 0.96 | 303 (365 NULL) |
    | 2025-10-07..11-14 | 10,152 | 1.419 | 0.884 | 1.14 | 0.54 | 0.54 | 0.53 | 2,456 |
    | 2025-12 | 8,135 | 1.340 | 1.342 | 2.50 | 0.91 | 0.71 | 0.59 | 1,487 |
    | 2026-02-25..03-25 | 8,207 | 1.304 | 1.394 | 1.43 | 1.08 | 1.04 | 1.00 | 601 |
    | 2026-10-06..11-14 | 10,151 | 1.404 | 1.490 | 1.52 | 1.08 | 1.04 | 0.99 | 791 |
    TOI matches official to 0.01 minute in every window.
  - Defect: the SOG HGB training seasons (2024-10..2026-04) hold a corrupted
    stretch, at least 2025-10 to 2025-12: top-unit PP players stored at
    53-71% of their official minutes and PP time credited to players who had
    none (in October-November the team total is 15.8 vs 25.3 official
    skater-minutes). Elsewhere stored values are close, with light-PP players
    over-credited about 1.4-1.5x (shift-overlap method) and some NULLs. The
    model learned a weakened, blurred PP effect; live 2026 values are near
    official, so top-unit shooters are underpredicted and light-PP players
    overpredicted (P2.50 step 1).
  - Route (needs operator approval; not started): (1) size the full scope,
    every regular-season date 2023-10..today, official vs stored (about 700
    small requests); (2) a governed repair of `pp_toi_minutes` from the
    official endpoint, through the restricted identity with a preview and
    receipt, since it overwrites populated historical values; (3) switch the
    daily fill to the official endpoint (shift overlap over-credits light PP
    players); (4) refit SOG HGB on repaired data as a shadow under the
    promotion rules. PP TOI is also a Points input (production `8cda6061…`,
    fit on 2023-24): check its training window in step 1.
- **Scope sized 2026-11-15** (operator "Yes, size the scope"; read-only;
  573 regular-season dates 2023-10-10..2026-11-14, one stats-API request
  each; scratch `tmp/pp_check/scope_fetch.py`, `scope_compare.py`, by-month
  table `tmp/pp_check/scope_by_month.csv`). 149,651 player-games matched;
  TOI agrees with official on all but 56. Top-unit ratio = stored / official
  PP minutes for players with 2+ official minutes.
  | Season | Rows | Official | Stored | Top-unit | Off 0.5+ min | Credited, official 0 | NULL |
  |---|---:|---:|---:|---:|---:|---:|---:|
  | 2023-24 | 47,084 | 1.379 | 1.189 | 0.79 | 9,201 | 6,252 | 0 |
  | 2024-25 | 44,164 | 1.240 | 1.172 | 0.88 | 6,064 | 4,778 | 0 |
  | 2025-26 | 46,704 | 1.317 | 1.160 | 0.69 | 13,145 | 7,697 | 2,096 |
  | 2026-27 | 11,699 | 1.418 | 1.510 | 1.00 | 1,040 | 919 | 2 |
  - Worst months (top-unit ratio): 2025-11 0.38, 2025-10 0.54, 2025-04
    0.56, 2025-12 0.62, 2026-01 0.63 (also 2,023 NULL); 2023-11/12 0.70-0.72.
    From 2026-02 the top unit is right (0.98-1.01); light-PP players stay
    over-credited (about 600 a month credited with PP time the NHL gives as
    zero).
  - 2023-24 is the season the 71,627-row shift-chart recovery repaired
    (VERIFIED COMPLETE below): those values reproduce the shift-overlap
    reconstruction, not the NHL's own `ppTimeOnIce` (top unit at 79%).
    Using the stats API as the source would supersede that recovery.
  - Repair size: 88,861 rows differ by 2+ seconds (29,450 by more than 0.5
    min), plus 2,098 NULL. Separately, 3,471 official player-games have no
    stored row (3,024 in 2024-25, 310 in 2025-26, 137 in 2023-24): a missing
    row, not a PP value, so outside a PP update.
  - Decision (a) made 2026-11-15: stats API is the source of record.
  - Decision (b) made 2026-11-15: all seasons (operator "All seasons").
  - Spot check (independent rebuild from official play-by-play situation codes
    x official shift charts, `tmp/pp_check/spot.py`): stats API vs rebuild
    mean gap 0.04 / 0.29 / 0.26 min in the Nov 2025 and Dec 2023 games where
    stored values are blanket per-team constants (0.35, 0.78, 0.72; stored vs
    rebuild 0.98 / 2.42 / 2.53); where stored equals the rebuild (Dec 2023,
    Nov 2026) the API differs by 0.19-0.31 on average, moving up to about a
    minute between players with team totals close. Shift-chart TOI matched
    official TOI for every player checked.
  - **Prepared 2026-11-15, not executed.**
    `backend/nhl/scripts/prepare_nhl_pp_toi_stats_api_correction.py`
    (`--fetch`, `--build`, `--verify`; tests
    `backend/nhl/tests/test_prepare_nhl_pp_toi_stats_api_correction.py`).
    Evidence, git-ignored: `artifacts/analysis/nhl/pp_toi_stats_api_correction_2026-11-15/`
    (573 official responses with SHA-256 manifest, 153,122 rows;
    `proposal.csv` SHA-256 `ba8736d72f255b3ca5293833ae0c4209763f8a0b25295c87b8eafe8ee0034702`;
    `official_without_stored_row.csv`; `sql/repair_<month>.sql` and
    `sql/rollback_<month>.sql`; `summary.json` with each statement's digest).
    Regenerate by rerunning `--fetch` then `--build --last-date 2026-11-14`.
  - Proposal: 90,531 rows (88,434 value changes, 2,097 NULL to official),
    24 monthly batches of 157-6,800 rows; 59,065 already correct; excluded
    54 TOI mismatches and 1 team mismatch; 10 stored rows with no official
    row; 3,471 official player-games with no stored row (not inserted).
    Each batch is one guarded UPDATE that passes `validate_correction_sql`:
    every key pinned to its game, player, stored team and current value
    (NULL-safe); unless all rows match, a cast raises and nothing changes.
    Read-only verify 2026-11-15: original 90,531, corrected 0, missing 0,
    other 0.
  - Execution path chosen 2026-11-15 (operator "SQL editor blocks"; the
    executor's Keychain admin login is not on this Mac): one paste-ready
    block per batch, `sql/editor_<month>.sql` (grant role, the unchanged
    guarded UPDATE, reset, revoke, check revoke, commit; 3-293 KB), run by the
    operator as `postgres`, then `--verify`. Alternative kept:
    `execute_nhl_source_correction.py` per batch (SQL file,
    its SHA-256 from `summary.json`, authorization reference), which grants
    the restricted `proppadia_nhl_source_correction` role (UPDATE on
    `pp_toi_minutes` and `shot_attempts` only) and revokes it in the same
    transaction; then `--verify` (expect corrected 90,531). Needs operator
    approval to execute. Effect: live PP TOI inputs for production SOG and
    Points change from the next daily run (5,880 rows of 2026-27 change,
    mostly light-PP players losing over-credited time).
  - **EXECUTED 2026-11-15** (operator "Yes, execute"): all 24 editor blocks
    run by the operator as `postgres` in the Supabase SQL editor, 18:12-18:40
    UTC; every receipt `correction_role_still_granted = false`. Read-only
    verify (research identity): original 0, corrected 90,531, missing 0,
    other 0; correction role members 0. Independent recheck of all 149,651
    matched player-games against the official evidence: stored = official
    in every season (top-unit ratio 1.00); 33 rows still differ, all among
    the 55 excluded (TOI or team mismatch). A first attempt at the 2025
    blocks did not commit (verify showed no change); a second run of the
    2025-11 block after it committed raised `PP_TOI_STATS_API_GUARD_FAILED`
    (`matching_rows=0`) and rolled back: a repeat run errors rather than
    passing silently, with no change either way. Receipt:
    `execution_receipt.json` in the evidence directory (SHA-256
    `f8177283fcc27a27117ab8a08db9216cee0ef3a35152aec12f1a237bbd53329d`).
  - Decision (c) made 2026-11-15 (operator "Yes, switch it"). Prepared, not
    applied: migration `backend/nhl/sql/migrations/20261115_pp_toi_official_fill.sql`
    (+ rollback; operator block
    `backend/nhl/sql/repairs/operator_sql_editor_pp_toi_official_fill.sql`;
    read-only check `verify_nhl_pp_toi_official_fill.sql`) adds
    `nhl.fill_pp_toi_minutes_from_official(bigint, jsonb)`: SECURITY DEFINER,
    execute for `proppadia_nhl_ingest` only, fills NULL rows only with
    round(ppTimeOnIce / 60, 2) when 0 <= PP <= TOI and stored TOI is within
    0.05 min of official. `fill_pp_toi_minutes_for_date.py` fetches the stats
    API per game (`official_get`, family `SKATER_TIME_ON_ICE`) and calls it;
    a game with no rows or a failed fetch was at first filled by shift overlap
    (replaced 2026-11-16, below); until the function exists the fill is
    unchanged. Receipt fields
    `official_fill_function_available`, `official_fills`,
    `official_source_games`, `shift_overlap_games`. Tests
    `backend/nhl/tests/test_pp_toi_official_fill.py`. Live fetch check
    2026-11-15: game 2026020312, 36 of 36 official values equal the corrected
    stored values. Full NHL suites pass (840); 6 `backend/tests` failures
    predate this change and are tracked above.
  - **Applied 2026-11-15** by the operator as `postgres` (SQL editor block).
    Verify before: installed false. Receipt: installed, daily_can_execute
    true, anon_can_execute false, security_definer true. Verify after:
    research_can_execute false, public_execute false, search_path_fixed
    true. Dry run of the fill for 2026-11-14 (rolled back): 14 of 14 games
    from the stats API (36 rows each), 0 fills (all populated), 0 conflicts
    (stored equals official), invariant 0 bad team-games.
  - **2026-11-16 first natural receipts:** both daily runs for 11-15 show
    `official_source_games` 5 of 5 and 0 shift-overlap games, but 24
    confirmed conflicts, all in game 2026020329 (VAN at VGK). Cause: the
    postgame run (`nhlpostgame_20261115_20261116T052143249378Z_e4ce44de`)
    asked the stats API at 05:22Z, about 40 minutes after the game, and got
    an empty response (21 bytes; the other four games returned 180 rows);
    the fill fell back to shift overlap, and because every fill is NULL-only
    those values could not be replaced by the official ones. Shift overlap
    stored more PP time than official on all 24 (e.g. 1.95 vs 1.42 min).
    Fix: when the official fill function exists, a game with no official
    rows or a failed fetch is left NULL for a later run (next daily run
    fills it), never shift overlap; the end-of-run team invariant skips those
    games; receipt field `official_pending_games`. Shift overlap remains only
    where the official function is not installed. Tests
    `test_pp_toi_official_fill.py`. Correction of the 24 rows prepared (no
    database write): `prepare_nhl_pp_toi_stats_api_correction.py --fetch|--build|--verify
    --first-date 2026-11-15 --last-date 2026-11-15 --evidence
    artifacts/analysis/nhl/pp_toi_stats_api_correction_2026-11-16` (new
    `--first-date`/`--evidence` options so the completed repair's proposal
    and receipt stay intact): 156 already correct, 24 to change, one batch,
    operator block `sql/editor_2026-11.sql`. Verify before: original 24.
    Effect on 11-16 predictions: the 11-15 VAN values enter the last-10 PP
    averages of VAN skaters playing 11-16 (about +0.05 min each); the
    situation inputs add nothing to SOG V2 (P2.52), so no rerun.
  - **Applied 2026-11-16** by the operator (SQL editor block, 16:10:02Z):
    batch 2026-11, 24 rows, correction role still granted false. Verify
    after: original 0, corrected 24, missing 0, other 0.
  - Open: the 3,471 missing
    stored rows; SOG HGB and Points refits on corrected data (P2.50,
    IMP-034/035/037).
  - Decisions as first listed: (a) make the stats API
    `ppTimeOnIce` the PP TOI source of record, superseding the shift-chart
    method and the 2023-24 recovery; (b) repair scope (all seasons, or the
    model training windows 2023-10..2026-04 first); (c) whether the daily fill
    switches to the stats API (it publishes after the game, like shift
    charts). Then a guarded repair with preview and receipt through the
    restricted identity, and refits (SOG HGB shadow; Points research) under
    the promotion rules.

### P2.44 Daily role-change watch (ice time and PP time vs last season)

- Status: **DONE 2026-11-06** (operator: "Yes, build it" — a way to see role
  changes without manual stat checks). Extends the existing input watch
  (P2.38) instead of adding a new report; no model change.
- Trigger: Kent Johnson (CBJ) Points 0.5 on 2026-11-06, model 38% vs market
  50%. TOI 17.3 (2024-25), 13.2 (2025-26), 18.4 now; PP 1.3 to 3.3; points
  per game 0.87, 0.29, 1.00. The Points rate input (`own_rate_k30`) counts
  last season's 76 games like this season's 14, so it reads him like
  2025-26.
- Built: `role_changes`, `role_read` and a "Role changes vs last season"
  section in `backend/nhl/input_watch.py`; one-time usage table
  `backend/nhl/scripts/build_nhl_prior_season_usage.py` (built 2026-11-06 for
  2024 and 2025: 886 and 929 players); scheduled runs record the watch path.
  Rules and output in the capture contract ("Role changes in the input
  watch"). Tests: `backend/nhl/tests/test_input_watch.py`.
- First run (2026-11-06 08:30 PT data): 40 role-change players, PP scale
  1.39; 6 read "model likely behind" (Kent Johnson, Owen Power, Maxim
  Shabanov, Jackson LaCombe, Quinn Hughes, Kirill Kaprizov; all role up,
  model 6-15 points below the market on the Points 0.5 Over), 1 "model
  further along" (Macklin Celebrini, 77% vs 65%), 3 mixed with the model
  below the market; 17 agree within 5 points; 13 have no two-sided market.
- Thresholds (2.5 TOI minutes, 1.0 PP minutes, 5-point gap) are first
  choices, not tuned.
- First grading (2026-11-06,
  `backend/nhl/scripts/research_nhl_role_change_reads.py --start 2026-10-26
  --end 2026-11-05 --points-start 2026-11-01`; current models only: SOG HGB
  from 10-26, Points goals+assists from 11-01; last capture before first
  puck drop, quotes to one minute before it). Lower log loss is better.
  - Points 0.5, model and market 5+ apart on a role-change player: 106
    picks, 79 players, Over 37.7%, model 38.3%, market 42.8%, log loss model
    0.673 vs market 0.651 (market better). "Model behind" (45): Over 44.4%,
    model 40.7%, market 45.4%, 0.718 vs 0.681. Supports the Points read.
  - SOG 1.5, 5+ apart: 191 picks, 109 players, log loss model 0.595 vs
    market 0.625 (model better), every read group included; role up with
    the model above the market: 65 picks, Over 70.8%, model 70.4%, market
    61.1%. The SOG model reads recent TOI and per-60 rates, so it follows a
    role change sooner than the market here. Highlights therefore list SOG
    gaps on role-change players as "the SOG model has been the better
    guide".
  - Small samples (5 Points slates, 11 SOG slates, players repeat). Rerun
    the script with a later `--end` after a few more weeks before treating
    either direction as settled.
- Role-down SOG Over check, 2026-11-24 (operator: "Yes, role-down check"; raised by
  Terry and Nichushkin on the 11-23 watch, model leaning Over against a smaller role).
  Same rebuild as the grading script, 2026-10-26..11-23 (SOG reads on 18 slates for
  role down; scratch `tmp/role_down/`), SOG 1.5, outcomes from postgame reconciliation;
  log loss x1000 model minus market (negative = model better), Over ROI at $10 and the
  market no-vig price. Rows repeat players across slates.
  - Role down, model Over 5+ points (the Terry/Nichushkin case): 45 rows, 19 players,
    won 51.1%, model 61.6%, market 54.3%; model +20.7 (SE 24.2); Over ROI -4.1% (SE 14.4).
    Model Over 0-5: 84 rows, won 45.2%, model 56.1%, market 54.0%; model +12.7 (SE 5.9).
    Together (129 rows, 42 players): won 47.3% vs market 54.1% (player-clustered SE 3.8),
    Over ROI -11.5%.
  - Role down, model Under 5+: 136 rows, won 37.5%, model 36.3%, market 45.9%; model
    -25.8 (SE 17.0). All role down (379 rows, 83 players): won 44.1%, model 46.7%, market
    49.5% (clustered SE 2.1); Over ROI -11.9%. The market overprices SOG Overs for
    players whose role shrank, and the model's Over leans there are wrong.
  - Role up, model Over 5+: 222 rows, won 64.0%, model 69.7%, market 62.0%; model +7.6
    (SE 11.8). The 11-06 result (Over 70.8%, model better) did not hold. All role up
    (890): won 60.9%, market 58.5%, model 59.6%.
  - Reading: on role-change players the SOG model is no longer clearly the better
    guide; it is better where it leans Under on a role-down player and worse where it
    leans Over. The input watch's highlight ("the SOG model has been the better guide")
    rests on the 11-06 grading and is now stale. Was open (operator to choose): change the
    watch's SOG wording or add role-down Overs as removal candidates, as for Points.
  - Wording changed 2026-11-25 (operator: "I'm open to your suggestion", then "Yes,
    apply it"): the highlight now splits SOG role-change players into role down with
    the model above the market (market the better guide), role down with the model 5+
    below (model the better guide), and role up 5+ apart (information only), each
    citing its 11-24 sample. `render_highlights` in `backend/nhl/input_watch.py`; test
    `test_sog_role_change_highlights_split_by_what_the_record_shows`. Not done (offered,
    not chosen): grading role-down SOG Overs as removal candidates.
- Role change as a SOG input, 2026-11-24 (operator: "testing role change as an input ... move
  to the front of the line"; wants a real fix, not calibration). V2's 5/10/20-game windows
  cross the season boundary and it has no input for last season's ice time.
  `backend/nhl/scripts/research_nhl_sog_role_change_input.py` (read-only; output
  `artifacts/analysis/nhl/sog_role_change_input_2026-11-24/`). ROLE = V2 + last season's TOI
  and PP TOI per game, this season's PP TOI so far, and the two changes (season so far minus
  last season); ROLE_D = V2 + the two changes. Poisson log loss x1000 vs the V2 recipe
  (negative = better), date-clustered 95% CI:
  - Early-season holdout (fit 2024-25, score 2025-10..12, 22,366 rows): ROLE -0.85
    [-1.84, 0.11]; role down (1,503) -1.12 [-4.55, 2.22]; role up +4.20 [1.11, 7.26].
  - Late holdout (2026-01..04, 24,215): ROLE -0.47 [-1.22, 0.29]; role down -0.22.
  - Live (graded 2026-10-25..11-23, 7,322): ROLE +0.53 [-0.48, 1.73]; role down (727)
    +2.58 [-1.36, 6.63]; role up +4.36 [0.55, 8.23]. ROLE_D within +/-1.5 everywhere.
  - Result: no gain; not a contributor. The model already prices role-down players at the
    right average level: P(Over 1.5) live 36.0% (production 36.0%) vs 34.9% actual; early
    holdout 31.5% vs 31.9%. On two-sided lines the market is the one too high there (live
    role down, 454 lines: actual Over 34.1%, market 38.8%, V2 recipe 35.0%).
  - Where the overstatement is: in the model's departures from the market, not its level.
    Production SOG 1.5 vs two-sided market, 2026-10-25..11-16 (2,357 lines; market rows end
    11-16): model above market by 2-5 points won 56.9% (model 60.6%, market 57.1%); by 5-10,
    59.7% (65.5%, 58.4%); by 10+, 72.2% (73.8%, 57.5%). Below market by 5-10, 47.4% (41.2%,
    48.4%); by 10+, 39.0% (33.3%, 46.7%). Small and medium departures land at about the
    market's price, large ones mostly at the model's: overconfident where it disagrees, the
    same reading as the MLB strikeout model (MLB backlog, two-part structure). On role-down
    players the Over departures carried nothing (role-down check above). The live model
    averages 42.5% Over vs 42.1% actual overall.
  - Reading: "Overs overstated" is a selection effect: the bets are the rows where the model
    sits above the market, and those carry the model's error. The fix to find is why small
    and medium departures are wrong, input by input (an audit of the departures, as the MLB
    disagreement audit did), not the season's level. A market blend would be the
    calibration-type fix MLB adopted for strikeouts; it needs operator approval.
- Departure audit, 2026-11-24 (operator: "Yes, audit departures").
  `backend/nhl/scripts/research_nhl_sog_departure_audit.py` (read-only; output
  `artifacts/analysis/nhl/sog_departure_audit_2026-11-24/`). V2 recipe out of sample at SOG 1.5:
  2025-26 fold A (fit 2024-25, score to 2025-12) and fold B (score 2026-01..04) against the
  median no-vig of books quoting both sides in the 7 pm ET snapshot (`odds_history`); 2026-27 live
  (fit both seasons, 10-25..11-16, weekly evaluation's two-sided consensus). 12,849 lines,
  147 dates. Realization = slope of (Over - market) on (model - market): 1 = the departure is
  all real, 0 = noise; date-clustered 95% CI.
  - Overall 0.29 [0.12, 0.44]: under a third of the model's distance from the market is real.
    Over leans 0.45 [0.25, 0.65]; Under leans 0.13 [-0.09, 0.34], nearly noise. Level is right
    (model 58.5%, market 58.5%, won 59.2%).
  - By window: 2025-26 Oct-Dec 0.18, Jan-Apr 0.03; live 0.68 (Over 0.76, Under 0.57), where the
    model also beats the market (log loss 0.6456 vs 0.6513; 2025-26 0.660 vs 0.655). The live
    model is fit on two seasons (the folds on one to one and a half), and the live market is
    built differently, so the windows are not like for like.
  - Segments (games this season, TOI trend, SOG/60 streak and season vs last, PP TOI, position,
    home, rest, team and opponent shots, market price): no input concentrates the error; most
    groups are 0.0-0.6 with wide intervals. Higher where the market is already high (Over leans
    at 65%+ market: 0.82) or the player is a heavy-PP shooter (3+ PP minutes: 0.75).
  - An input regression flagged `league_prior` and `is_defense`; that is collinearity
    (`league_prior` is fixed per season and position). Refit without `league_prior`: no change
    (log loss 0.6575 vs 0.6577; realization 0.29 vs 0.29). Not a defect.
  - Reading: no single input is over-read; the departures are weak across the board, more so on
    Unders. That points to information the model lacks rather than one wrong input -- the market
    knows tonight's deployment and news. The Points research (P2.58 area) found tonight's PP unit
    and linemates behind most of its gap; the SOG equivalent is the P2.64 trial data (tonight's
    units) with shift-chart history for training (candidate structure item 3). Scratch check
    `tmp/departure_followup.py`.
- Deployment as a SOG input, 2026-11-24 (operator: "Yes, test deployment").
  `backend/nhl/scripts/research_nhl_sog_deployment_input.py` (read-only; output
  `artifacts/analysis/nhl/sog_deployment_input_2026-11-24/`; deployment from
  `tmp/points_lines_hist/actual_lines_2023_2026.pkl`, official shift charts to 2026-11-21, 96-99%
  of rows). Same windows and markets as the departure audit. PREV = V2 + the previous game's
  PP1, PP share, line number, 5v5 share and linemates' SOG/60; NOW = the same for tonight;
  NOW_CARD = tonight's PP1, line number and linemates only (what a projected lineup publishes).
  Poisson x1000 vs V2 recipe on every row; SOG 1.5 two-sided log loss and departure realization:
  - 2025-26 Oct-Dec (6,230 lines; market 0.6562): V2 0.6601, realization 0.17; PREV +0.19 on all
    rows, 0.6612; NOW_CARD -8.55 [-10.29, -6.70], 0.6560, realization 0.52 [0.30, 0.70].
  - 2025-26 Jan-Apr (4,135; market 0.6548): V2 0.6602, 0.03; PREV -1.24 [-2.16, -0.34], 0.6590;
    NOW_CARD -6.19 [-7.97, -4.42], 0.6553, 0.49 [0.27, 0.72].
  - Live 2026-10-25..11-16 (2,357; market 0.6513): V2 0.6456, 0.68; PREV -1.60 [-2.85, -0.17],
    0.6436, 0.78; NOW_CARD -7.48 [-9.85, -4.88], 0.6427, 0.77.
  - NOW (adds tonight's PP share and 5v5 share) is better again (-10 to -14) but those move with
    the game's penalties, so not a lineup's information.
  - Reading: tonight's lineup card is the missing information. With it the 2025-26 model closes
    90-105% of its log-loss gap to the market, and its departures go from mostly noise to about
    half real; the previous game's deployment adds only a little. Tonight's values come from the
    shift charts (in-game changes included), and a projected lineup is less accurate (NHL.com
    projected units match the actual 53%, top line 77%), so this is an upper bound. Next: P2.64
    evaluation scores how close Daily Faceoff's PP1 and lines come to the actual, then a SOG
    candidate trained on actual units and run live on the projected ones (shadow, operator
    approval).
  - Split, 2026-11-24 (operator: "Yes, split the gain"; same script, sets NOW_PP1, NOW_LINE,
    NOW_MATES, PREV_PP1). "Tonight" = the predicted game's own deployment, from its shift chart
    after it was played. Poisson x1000 vs V2 recipe, all rows (Oct-Dec / Jan-Apr / live):
    tonight's line number -5.98 / -4.94 / -4.48; tonight's PP1 -2.50 / -2.36 / -3.93; linemates'
    SOG/60 -0.91 / -0.37 / -0.35; last game's PP1 -0.52 / -0.67 / -0.34 (none significant).
    SOG 1.5 vs market (log loss): line 0.6576 / 0.6583 / 0.6447; PP1 0.6574 / 0.6566 / 0.6435.
  - Correction to the reading above: most of the card's gain is the line number, and actual line
    numbers are ranked by tonight's 5v5 ice time, so it carries the night's TOI (benchings,
    injuries, game script) -- an outcome, not lineup information. The Points tests found line
    number adds nothing when known pregame. The knowable part is the PP1 change from the last
    game: tonight's PP1 is worth about -2.4 to -3.9, the last game's about -0.5, and Daily
    Faceoff names 92.7% of the PP1 vs 89.2% for repeating the last game (P2.64, 22 team-games).
    So the realistic gain from projected lineups is small, not most of the gap. Next would be a
    leak-free line definition (the projected or first-shift line, not TOI rank) before any
    shadow.
  - Starting lineup, 2026-11-24 (operator: "Build the starting lineup version from shift charts
    and test it"). No source keeps pregame lineup history: NHL.com replaces one daily article;
    Daily Faceoff and PuckPedia's free page show only today (PuckPedia's `day=` link parameter
    returns today's lineup for 2025-12-03); the Internet Archive kept Daily Faceoff's VGK page
    108 times in 2023-2026, a few a month. PuckPedia's paid data service is unasked (operator's
    decision). Official history that does exist per game (checked 2026-11-24 on 2025020400): the
    NHL roster report `nhl.com/scores/htmlreports/<season>/RO02nnnn.HTM` (dressed players, scratches,
    coaches; "Starting Lineup in Bold" = the six on the ice at the opening faceoff, starting goalie
    included), gamecenter `right-rail` (scratches per team) and `play-by-play` `rosterSpots`
    (dressed players): who played and who started, not lines or PP units.
    `backend/nhl/scripts/build_nhl_starting_lineups_history.py`: the same grouping on
    the first period's 5v5 time and the team's first 60 PP seconds (under 20 PP seconds in the
    game: previous game's starting PP1, 4.6% of team-games); `actual_units(ev_until, pp_first)`
    in `research_nhl_dailyfaceoff_accuracy.py`. Output (git-ignored)
    `artifacts/analysis/nhl/sog_deployment_input_2026-11-24/starting_lines_2023_2026.pkl`, 152,850
    player-games. On 11-21: starting unit = full-game unit for 59.5% of players, PP1 98%.
  - Starting card (PP1, line, linemates) vs V2 recipe, all rows x1000 (Oct-Dec / Jan-Apr / live):
    -3.47 [-4.57, -2.37] / -2.78 [-3.91, -1.55] / -3.18 [-4.93, -1.53]; parts: line -2.41 /
    -1.09 / -1.35, PP1 -0.55 / -1.26 / -0.85, linemates about -0.4. SOG 1.5 vs market: 0.6590 /
    0.6594 / 0.6445 (V2 0.6601 / 0.6602 / 0.6456; market 0.6562 / 0.6548 / 0.6513): closes about
    28% / 15% of the 2025-26 gap; departure realization 0.26 / 0.13 / 0.73 (V2 0.17 / 0.03 /
    0.68). Previous game's full deployment: +0.19 / -1.24 / -1.60.
  - Reading: the coach's starting card is real pregame information worth about -3 x1000 on
    every row, half of what the full-game card showed (the rest was the night's ice time). It
    narrows the gap to the market by a sixth to a quarter, not most of it; the market's edge on
    SOG is mostly elsewhere. It is the best-supported deployment input so far: a SOG candidate
    trained on starting units and fed Daily Faceoff live would earn part of the -3 (Daily
    Faceoff vs starting units below).
  - Goalie starts and teammates out, 2026-11-24 (operator: "Test goalie starts and teammates out
    for SOG"). `backend/nhl/scripts/research_nhl_sog_goalie_absences.py` (read-only; output
    `artifacts/analysis/nhl/sog_goalie_absences_2026-11-24/`). Starters from
    `nhl.goalie_game_logs_raw.start_flag`; GOALIE = opposing starter's share of his team's last 20
    starts, his shrunk prior save % (.900 over 600 shots), own starter's share; OUT = summed V2
    expected SOG and count of the team's regulars (3+ of the last 5 games) not in tonight's lineup
    (1.78 per team-game). x1000 vs V2 recipe, all rows (Oct-Dec / Jan-Apr / live): GOALIE +1.00
    [-0.13, 2.16] / +0.19 / -0.14; OUT +0.21 / -0.55 [-1.14, 0.04] / -0.63 [-1.32, 0.10]; BOTH
    +0.22 / +0.17 / -0.69 [-1.40, -0.05]. SOG 1.5 vs market: BOTH 0.6624 / 0.6608 / 0.6441 (V2
    0.6605 / 0.6602 / 0.6456). Rows facing a low-share starter (52%) or missing a regular: within
    about +/-1.4. Result: no gain; not contributors (V2 already reads opponent shots against and
    the player's own recent ice time, which moves when a teammate is out). Same as the Points
    test of a top player out (P2.58 area).
  - MoneyPuck data for research, 2026-11-24 (operator: "Yes, download them for research
    testing"; the external drive `ACASIS 1/nhl` holds MoneyPuck season totals, which leak per
    game). Downloaded from moneypuck.com/data.htm (data updated 2026-11-24 08:36 ET) to
    `artifacts/raw/nhl/moneypuck/2026-11-24/` (git-ignored; `SHA256SUMS` there): game-by-game
    lines and pairings (5v5) and skaters (all, 5on5, 5on4, 4on5, other) for 2023-24..2026-27,
    shots 2025-26 and 2026-27 (2023-24 and 2024-25 copied from the drive), `all_teams.csv` (team
    games by situation, 2008 on) and the two data dictionaries. Every regular-season game: 1,312 a
    season, 384 in 2026-27 to 11-23 (same as our shift charts); NHL game and player IDs. Terms:
    free for non-commercial use, credit MoneyPuck; any other use needs their approval -- ask
    before a model built on it goes live. Re-download: the file links on that page
    (`peter-tanner.com/moneypuck/downloads/seasonPlayersSummary/{lines,skaters}/<season>.zip`,
    `.../shots_<season>.zip`, `moneypuck.com/moneypuck/playerData/careers/gameByGame/all_teams.csv`).
    Planned tests for SOG: (1) expected PP time tonight from both teams' penalties drawn and taken
    (candidate structure item 2); (2) shooter shot quality and on-net rate from shots; (3) line
    shot rates together (strict prior) instead of individual linemate rates.
    Done 2026-11-24 (operator: "Yes, move them"; rsync, `diff -rq` clean, checksums verified,
    local copy deleted; restore command in `docs/README.md`). Was open (operator 2026-11-24, "put
    in a reminder to move the files once we're finished"): when tests (1)-(3) are done, move `artifacts/raw/nhl/moneypuck/2026-11-24/` (1.1 GB) to
    `/Volumes/ACASIS 1/proppadia_nhl_external_backup_v1/moneypuck/` (rsync, diff, then delete
    locally) and record it in `docs/README.md` and `docs/Where To Look.md`.
  - Test (1) replaced: tonight's expected PP minutes was already tested 2026-11-15 (situation
    ablation, set C: holdout -0.57 n.s., live +2.0 worse); MoneyPuck's minutes are the same
    official data. Ran instead (operator: "Yes, test suppression") situation shot rates:
    `backend/nhl/scripts/research_nhl_sog_situation_suppression.py` (read-only; output
    `artifacts/analysis/nhl/sog_situation_suppression_2026-11-24/`). Per team, last 20 games,
    shrunk to the previous season's league rate: team SOG per 60 on the 5-on-4 PP and at 5-on-5,
    opponent SOG allowed per 60 killing 4-on-5 and at 5-on-5 (2025-26 10th-90th percentile: PP
    for 45.6-56.3, PK against 45.0-56.7, 5v5 23.5-29.0); matchups = player's PP minutes x opponent
    PK rate, non-PP minutes x opponent 5v5 rate. x1000 vs V2 recipe, all rows (Oct-Dec / Jan-Apr /
    live): rates +0.43 / -0.46 / +0.02; rates + matchups +1.03 [0.03, 2.03] / -0.35 / -0.37;
    matchups alone -0.14 / -0.09 / +0.08; heavy-PP players (2+ PP minutes) within -0.4 to +2.5.
    SOG 1.5 vs market: no change (0.6608 / 0.6596 / 0.6447 vs V2 0.6605 / 0.6602 / 0.6456).
    Result: no gain; not a contributor (V2's opponent shots against per game already carries
    it, and team differences are small next to a player's own volume). A first run shrank the PK
    rate to the league shorthanded shots-for rate (a bug, fixed before reading; same reading).
    Remaining MoneyPuck tests: (2) shooter shot quality, (3) line shot rates together.
  - Test (2), shooter shot quality (operator: "Run the shooter shot-quality test next";
    candidate structure item 5). `backend/nhl/scripts/research_nhl_sog_shot_quality.py`
    (read-only; output `artifacts/analysis/nhl/sog_shot_quality_2026-11-24/`). MoneyPuck
    unblocked attempts per player-game (game id = season x 1,000,000 + MoneyPuck id; on-goal
    count equals the official SOG on 98.8% of 2024-26 player-games). Last 20 games, strict prior:
    on-net rate (shrunk to the position's prior-season rate over 40 attempts), MoneyPuck's
    expected on-net rate, the difference, unblocked attempts per 60, shot distance, rebound and
    rush shares. x1000 vs V2 recipe, all rows (Oct-Dec / Jan-Apr / live): accuracy (on-net,
    expected, difference) -0.89 [-1.93, 0.22] / -0.87 [-1.80, 0.04] / -0.12; volume (attempts per
    60, distance) +0.17 / -0.60 / -0.06; all seven -1.50 [-2.47, -0.54] / -0.58 / +1.22 [-0.28,
    2.75]. SOG 1.5 vs market: unchanged (accuracy 0.6606 / 0.6597 / 0.6458 vs V2 0.6605 / 0.6602
    / 0.6456). Result: at most a small gain on 2025-26 that does not show live or on priced lines;
    not a contributor now. Accuracy is the only part worth a recheck later in the season (live
    window is 4 weeks).
  - Test (3), line shot rates together (operator: "Run the line shot-rates test next").
    `backend/nhl/scripts/research_nhl_sog_line_rates.py` (read-only; output
    `artifacts/analysis/nhl/sog_line_rates_2026-11-24/`). Tonight's unit = the player and his
    starting linemates (starting lineup from shift charts); its history = MoneyPuck 5v5 line and
    pairing games before tonight (from 2023-24): SOG per 60 together, shrunk to the league line or
    pair rate over 30 minutes (2025-26 10th-90th percentile 23.3-32.7), and minutes together
    (median 65; 7% new combinations). x1000 vs V2 recipe, all rows (Oct-Dec / Jan-Apr / live):
    line rates alone +0.00 / -0.51 / -0.00; starting card -3.47 / -2.78 / -3.16; card + line
    rates -3.10 / -3.03 / -3.06, i.e. vs the card alone +0.38 / -0.26 / +0.10 (all span zero).
    SOG 1.5 vs market: card + line 0.6589 / 0.6585 / 0.6445 vs card 0.6590 / 0.6594 / 0.6445.
    Result: no gain; the unit's shot rate together adds nothing beyond the players' own rates and
    the starting card. MoneyPuck tests (1)-(3) are finished; the move to the drive (above) is due.
  - Game totals and win probability as SOG inputs, 2026-11-24 (operator: "Yes, test totals";
    candidate structure item 4; for Points the largest gain tested, P2.55).
    `backend/nhl/scripts/research_nhl_sog_game_totals.py` (read-only; output
    `artifacts/analysis/nhl/sog_game_totals_2026-11-24/`), inputs reused from
    `research_nhl_points_game_totals.game_inputs` (morning 14:00 UTC lines 2023-24..2025-26, 4,213
    of 4,321 games; 2026-27 morning observation, 75% of live rows). x1000 vs V2 recipe, all rows
    (Oct-Dec / Jan-Apr / live): totals -1.36 [-2.23, -0.49] / -0.98 [-1.82, -0.16] / -0.13;
    starting card -3.47 / -2.78 / -3.16; card + totals -3.59 / -3.52 / -3.34 (vs the card alone
    -0.12 / -0.75 [-1.55, 0.03] / -0.18). SOG 1.5 vs market (market 0.6562 / 0.6548 / 0.6513): V2
    0.6601 / 0.6602 / 0.6456, totals 0.6589 / 0.6589 / 0.6447, card + totals 0.6580 / 0.6578 /
    0.6438; departure realization 0.34 / 0.25 / 0.76 (V2 0.17 / 0.03 / 0.68).
  - Reading: game script is a real, smaller SOG input (about -1 alone on 2025-26, not yet seen
    live on 4 weeks and 75% coverage) and partly overlaps the starting card. Card + totals close
    about half of the 2025-26 gap on priced lines (54% / 44%), the most of any SOG combination;
    the other half remains. A SOG candidate would be V2 + starting card + totals, trained on
    starting units and morning lines, fed Daily Faceoff and the morning capture live (route A
    shadow, operator approval).
  - Shadow built 2026-11-24 (operator: "Build candidate anyway", after noting parity models
    did not beat the market through the station search -- Points P2.55 -- and that top-down may be
    the better route). Third arm `SOG_CARD_TOT` (`c57eed4e…`) in `backend/nhl/sog_candidate_shadows.py`:
    V2 frame + morning lines + starting card; live card from the latest Daily Faceoff capture before
    the run (`card_inputs`, `dailyfaceoff_observation`); runs without a capture wait
    (`WAITING_FOR_LINEUP`). First slate 2026-11-23 (11-23, 11-24 scored retrospectively); the grader
    now grades each arm on its own slates. Live coverage: card 77-80% of the run's rows (the run
    lists about 45 players a game, Daily Faceoff the dressed 36), lines 100%. First grade, 11-23
    only (252 player-games): x1000 vs V2 -1.72 / -2.40 / -2.04 at 1.5 / 2.5 / 3.5 (one slate; no
    two-sided rows yet). Review with the other arms at the month-end grades and the 4-week route A
    evaluation; no promotion without operator approval. Open (operator's point): top-down (book
    prices vs the sharp consensus) is unscoped in the repo.
    Objective (operator 2026-11-24): "reach parity with the market win rate and then find its
    differences ... evaluated for edge", and "another agreement check with the market to bolster
    confidence". The review reports all three: parity (two-sided log loss vs the no-vig market),
    the differences graded for edge, and plays where the arm and the market agree.
- Removal candidates graded daily (implemented 2026-11-08, operator
  request; first deferred the same morning): each watch grades the prior
  slate's Points 0.5 model-side plays on "model likely behind" players at $10
  and the market no-vig price, with the season so far (capture contract,
  "Removal candidates graded"). First grade: 2026-11-06 1-5 (+$45.17 saved),
  2026-11-07 11-12 with 1 void (+$38.34 saved); season 12-17, +$83.51 saved.
  The operator's five station removals on 11-07 (Harley, Carrier, Hronek,
  McTavish, Finnie) went 2-3 by hand at search prices, about $10.79 saved.
  Two slates are far too few; read the season line over weeks.

### P2.43 Plus-money picks: weekly collection until an evaluation is due

- Status: **COLLECTING (from 2026-11-02)**. Subject (operator, 2026-11-02:
  "I'm looking for fair odds plus money bands"): the model's underdog sides,
  whose model fair odds are plus money (model under 50%), banded by those
  fair odds, i.e. 8rain's fair-odds filter at +100 or longer, settled at the
  book's price; positive EV when the book is longer than fair. Operator: plus-money picks they
  chose in the past "seem to do well enough to support including"; the
  price view should "start using our newer model versions and run weekly
  until enough collected data for an evaluation is obtained". Their own bets
  are a separate question: `report_nhl_8rain_bets.py` (2026-11-02) reports them
  from the 8rain downloads, locally under `artifacts/analysis/nhl/8rain_bets/`
  (not committed). First run, 10-23 to 11-01: 222 NHL bets; 19 prop bets at
  plus-money prices, 3 of them at a model-underdog fair price; 8rain
  closing-line value on 208 prop bets, mean +0.47%.
- October evidence (updated Points model rescored, 0.5 line, best price at
  BetOnline/Novig/Kalshi; retrospective and in-sample): every plus-money
  model pick lost (Overs +100 to +130 15-27, Unders 35-51), mostly coin-flip
  picks below fair -133; plus-money picks at fair -133 or shorter went 14-8
  (too few). Heavy-favorite Unders (shorter than -300) 65-32, -22.4%.
- Collection: `report_nhl_sog_points_price_view.py --weekly-as-of`, run by the
  weekly evaluation schedule; `docs/nhl/plus_money_price_view.md`. Rows are
  the governed graded picks of the current production models (Points slates
  whose summary records the production identity `8cda6061…`; SOG HGB from
  2026-10-25). Prices: each book's latest EARLY/FINAL_PREGAME quote before the
  prediction (shared loader `two_sided_lines.production_quotes`), best across
  all books and at the operator's books. Per-slate prices cached under the
  weekly row cache (`prices/`).
- First build through 2026-11-01: Points 1 slate, SOG 8 slates. Positive-EV
  underdog sides at the operator's books by fair band: SOG 84 / 61 / 57 / 58,
  Points 3 / 3 / 0 / 1 (+100 to +129, +130 to +169, +170 to +249, +250+).
- Done when every fair-odds band of a market has 100 positive-EV underdog
  sides at the operator's books (the weekly console line shows the thinnest
  band and says READY): then evaluate by fair band, side and line, and propose
  a saved-search setting (fair odds range, EV) or none. No threshold is chosen
  from the weekly tables before that. The price-band tables of model picks at
  plus prices stay in the data (`plus_price_bands.csv`) as context.
- 2026-11-03: SOG Over 1.5 tracked on its own (the operator's original
  intent; the 2.5/3.5 underdog-Over watch continues within `sog`). Through
  11-02, positive-EV underdog Over 1.5 at the operator's books: 23 / 3 / 0 / 0
  by fair band (8-15 and 1-2). Any EV: 105 / 72 / 36 / 8 (-2.8%, -3.8%,
  -35.1%, +60.1%). Positive-EV underdog Over 1.5 sides at +170 or longer are
  rare (the model seldom prices 2+ shots under 37% with a longer book price),
  so the every-band readiness rule may not be met for this line.
  Same day: the Over 1.5 focus splits +100 to +129 into +100 to +109,
  +110 to +119 and +120 to +129 (`FOCUS_BANDS`; whole-market bands unchanged).
  Positive EV at the operator's books through 11-02: 13 / 6 / 4.
- 2026-11-03 historical check, season 2025-26
  (`research_nhl_sog_over_1_5_historical_bands.py`; out-of-sample refits of the
  SOG HGB family, archived 7 pm ET US-book prices, 12,623 quoted Over 1.5
  rows). Positive-EV model-underdog Over 1.5, all books, by fair band (+100 to
  +109 / +110 to +119 / +120 to +129 / +130 to +169 / +170 to +249 / +250+):
  81 / 47 / 15 / 18 / 6 / 22 picks, return -12.1% / +4.4% / +10.5% / +14.4% /
  +76.7% / +48.2%; BetOnline only 47 / 20 / 6 / 7 / 0 / 1. A full season fills
  no band to 100 at the operator's books. Model probability vs hit rate on
  quoted rows: 0.43 vs 0.50 (0.40-0.45) and 0.48 vs 0.52 (0.45-0.50); the
  model's underdog Over 1.5 sides averaged 0.41 vs 0.46 actual and 0.50
  implied by the best price. Measurement only (no calibration). Book plus
  money Over 1.5 where the model favors the Over: 286 picks, -2.8% / +7.6% /
  +7.6% at +100 to +109 / +110 to +119 / +120 to +129.
- 2026-11-03 edge filter on underdog SOG Overs at 2.5/3.5 (fair +100 or
  longer, positive EV; operator asked whether a 2-point edge minimum drops good
  picks). Live 10-25 to 11-02, operator's books: edge under 2 97 picks +25.3%,
  2+ 112 picks -0.6%. Season 2025-26 (same refit and archived prices as the
  Over 1.5 check; scratch `tmp/frondell_test/hist_o25_35.py`), BetOnline:
  under 2 1,037 picks -8.5%, 2+ 1,025 picks 0.0%; all books -1.7% (2,187) and
  -0.1% (2,512). The minimum does not remove better-returning picks over a
  season; no edge band was reliably profitable at the 7 pm ET prices. Model
  win rate ran above actual as edge rose (6+: 0.36 model vs 0.28 actual at
  BetOnline). Measurement only.

### P2.42 Pinnacle in the NHL odds capture

- Status: **CLOSED 2026-11-29 — week comparison run** (operator "Yes, run it").
  Retained captures 2026-11-22..11-28 (47 complete observations, 18 EARLY, 29
  CLOSING; read-only, scratch `tmp/pinnacle_week/`): `supplemental_merged_count`
  equals the bound events on all 47. Share of players (per game) with any
  Pinnacle line, by capture time PT:
  - Points: none before 7 AM; 88% 7-10, 79% 10-13; CLOSING 68-79%.
  - SOG: 9% before 7 AM; 69-70% 7-13; CLOSING 65-73%.
  - Saves: none before 7 AM, 14% 7-10, 42% 10-13; CLOSING 86% from 1 PM (39%
    or less earlier): Saves posts late, mostly near puck drop.
  - Moneyline: 75% before 7 AM, 98-100% after; totals posted on every game
    from 7 AM.
  - Pinnacle quotes one line per player: no alternate lines in any market.
  Closing-line benchmark: Pinnacle CLOSING prices are there for every game's
  Moneyline and about two thirds of Points and SOG players; closing-line value
  stays under "Not yet covered" in the weekly evaluation, to be built as its
  own item. Prior status: **LIVE CAPTURES VERIFIED 2026-11-04; week comparison
  due from 2026-11-09.** Every odds observation since the change merged one
  Pinnacle response per bound game: `supplemental_merged_count` was 4/4 on
  the 11-02 EARLY captures, 11/11 on 11-03 and 4/4 on 11-04, and 1 on each
  per-game CLOSING capture. Pinnacle rows appear in each `normalized_odds.jsonl`
  (50-74 per CLOSING game; 520-632 on the 11-game 11-03 EARLY captures). Props
  post later: the 11-04 05:45 PT capture had 72 Pinnacle rows, against 234 at
  08:30 and 11:30. The only capture without Pinnacle, 11-02 14:35Z, predates
  the change. Remaining: the week comparison under "Next". Prior status:
  **ADDED 2026-11-02; first live captures to check** (operator: "I
  want it for mainlines and props if available ... it's quality" driving it,
  not cost; members with wider book access are the primary audience, and the
  operator reaches Pinnacle prices through its clone bet105).
- Before: the NHL capture asked only for regions `us`, `us2`, `us_ex`, so
  Pinnacle (the provider's `eu` region) was never in NHL data. MLB pulled it
  by name for game lines only (`acquire_mlb_pinnacle_movement_panel_v1.py`).
- Probe 2026-11-02 (9 credits, `tmp/pinnacle_probe/`, not committed): Pinnacle
  returned h2h/spreads/totals for all 4 games and player points, SOG and
  assists for both games tested (26-32 outcomes per market); no saves or
  goals for those games. Against the morning capture: props margin 7.0%
  (typical book 7.0%, Novig 3.5%, BetOnline 6.4%), no-vig within about 1.4
  pts of consensus, best price across all books on 3% of prop sides and 12%
  among the operator's books (about 3 cents); game-line margin 2.8% (books
  4-5%, Novig 0.5%, Kalshi 1.0%), no-vig within 0.5 pts of consensus.
- Change: a second per-event call by bookmaker name, merged into the same
  event (capture contract, "Odds observations"; plan contract V3). The `eu`
  region was rejected because no reader filters books, so every market
  average would have taken in a dozen other books. +8 credits per paid
  event (32; 512 at the 16-game ceiling). The four stale capture tests from
  the `totals` addition (21 -> 24 credits per event) were corrected in the
  same change, along with three scorer tests left stale by the 2026-11-01
  cutovers (Points core-feature fixture; Saves lineage test pinned to the
  Phoenix V2 rollback path).
- Moneyline: the models' inputs are team statistics, so Pinnacle's h2h only
  joins the prices the lane records and evaluates against.
- Next: on the next daily, CLOSING and EARLY_TRIAL captures, confirm
  `supplemental_merged_count` equals the bound events and Pinnacle rows
  appear in `normalized_odds.jsonl`. Then compare, over a week, Pinnacle prop
  coverage by time of day (props may post later) and Saves coverage, and use
  its CLOSING prices as a closing-line benchmark beside the consensus.

### P2.41 Goalie game logs missing for most of 2025-26; Saves model reads team ID as a number

- Status: **2025 GAP FILLED; SAVES REFIT IN PRODUCTION 2026-11-01 (Phoenix V2 rollback); reconciliation
  starter rule open** (found during P2.39 team-goals research; operator:
  "goalie logs are too sparse; unreasonable considering we predict saves").
- `nhl.goalie_game_logs_raw` by regular season (read-only, research login):
  2023 and 2024 every game with skater logs (1,312 and 1,230); 2025 only
  354 of 1,312 games, all between mid-December 2025 and 2026-02-01
  (created 2026-01-09..02-01; October, November, early December and
  February-April have none); 2026 complete (226, written daily by postgame
  reconciliation's insert from the official boxscore).
- Effect: Saves features (`d5/d10_saves_per60`, `d5_shots_faced_per60`,
  `season_save_pct`, rest) come from goalie history, so 2026 slates early in
  the season scored with 2025 history missing its last two months; any
  goalie input for Points or a team-goals model has no 2025 holdout.
- Saves model (`backend/nhl/models/latest/goalie_saves/`, Poisson, fitted
  2025-10-09): `opponent_id` is in `feature_order` as a numeric input
  (coefficient -0.0010), i.e. a team ID used as a quantity; `start_prob` is
  a constant 1.0 at scoring. Not changed.
- Fix candidates (operator decision): fill the missing 2025 goalie rows from
  the official gamecenter boxscores (NHL API, free; the same source and
  insert as postgame reconciliation; only missing rows, populated values
  untouched), then review the Saves model inputs. 2023-24 boxscores are
  already retained under
  `artifacts/analysis/nhl/pp_toi_historical_recovery_2026-10-16/official_sources/`.
- **Filled 2026-11-01 (operator: "Yes, fill them").**
  `backend/nhl/scripts/backfill_nhl_goalie_logs_from_boxscores.py` fetched
  all 1,312 2025 regular-season boxscores (gzip with SHA-256 under
  `artifacts/analysis/nhl/goalie_log_backfill_2026-11-01/season=2025/boxscores/`),
  validated the rebuild against the 359 games already stored, then inserted
  with `ON CONFLICT DO NOTHING` through `proppadia_nhl_daily_login`
  (ingestion): 953 games, 3,789 rows, 0 conflicts. Receipt, exact rollback
  SQL, source rows and `goalie_backfill_2025_verify.sql` in
  `season=2025/apply_2026-11-01T181621Z/`. After: 1,312 of 1,312 games, 5,225
  rows, 2,611 starters; every month covered.
  - Validation on stored games (1,436 rows, values where both are known):
    team, opponent, home, date exact; saves 4, shots faced 2, goals allowed
    11, TOI 2, starter 2 differ (later NHL corrections; 2025020874 is stored
    with 0 TOI for both starters, a stored defect left as is).
  - Conventions: `start_flag` = the boxscore's `starter` (matches stored
    rows 1,414 of 1,416); a goalie with no ice time keeps NULL shots faced
    and 0 saves and goals allowed; the strength split (`ev/pp/sh_shots_faced`)
    is left NULL because stored rows use a different derivation (a shot moves
    between even strength and short-handed in about 28% of rows; 693 stored
    2025 rows are NULL already). The Saves model does not read it.
  - Not written: 10 goalies not bound in `nhl.player_external_ids` (the
    daily seed's identity rule; 3 of them are in `nhl.players`): 32 rows
    season-wide, 3 with ice time, 1 starter (2025021312). Games without two
    starters: 7 (2025020514-518 stored with NULL start flags, 2025020874,
    2025021312).
  - Noticed, not changed: postgame reconciliation sets `start_flag` by most
    ice time on the team (`run_nhl_postgame_reconciliation.py`), which
    mislabels a pulled starter; the boxscore `starter` flag is the correct
    source (74 such 2025 games).
  - **Fixed 2026-11-01 (operator: "please fix now").** The boxscore
    `starter` flag decides in all three places: grading's official goalie
    outcomes (`postgame_reconcile/core.build_outcomes`, method
    `OFFICIAL_BOXSCORE_STARTER_FLAG`), the staging validation contract
    (`staging_sync._authoritative_goalie_contract`, flag recorded in the
    evidence rows), and promotion's `start_flag`
    (`run_nhl_postgame_reconciliation._promote_stage` takes the official
    starters). Most ice time remains only as the fallback when a boxscore or
    retained evidence has no flag, so earlier evidence still verifies. Two
    flagged starters on one team fail closed. Tests
    `test_goalie_starter_rule.py`. Contracts updated: Prediction-Only
    Operational Contract (Saves settlement), Postgame Official Request
    Accounting Contract (staging starter).
  - 2026 rows already written by the old rule (boxscores fetched read-only to
    `goalie_log_backfill_2026-11-01/season=2026/boxscores/`): 20 rows in 9
    games disagree with the boxscore (10 team-games with a pulled starter:
    2026020015, 056, 067, 087, 104, 113, 185, 200, 212); in those games
    grading scored the reliever as the starter. Graded packages are
    immutable; the stored `start_flag` values are not changed without the
    operator (list in `tmp/p2_41_2026_starter_mismatches.csv`).
  - **Corrected 2026-11-01 (operator: "correct existing starter data").**
    `backend/nhl/scripts/correct_nhl_goalie_start_flags.py` set
    `start_flag` to the boxscore `starter` for every 2023-2026 goalie row with
    a usable flag (all 11,517), changing only `start_flag` and only where the
    stored value still matched the preview, in one transaction through
    `proppadia_nhl_daily_login`: 5,431 rows (2023 2,797 and 2024 2,592 were
    NULL; 2025 22: 20 NULL in 2025020514-518 plus the two zero-TOI starters
    of 2025020874; 2026 20: the 10 pulled-starter team-games). Receipt,
    before/after rows, exact rollback SQL and `start_flag_verify.sql` in
    `artifacts/analysis/nhl/goalie_log_backfill_2026-11-01/start_flag_correction/apply_2026-11-01T201908Z/`.
    After: every game has two starters (2023 2,624 / 2024 2,460 / 2025 2,623
    / 2026 452) except 2025021312, whose starter is an unbound goalie not in
    the table; no NULL flags; a re-run previews 0 changes. Graded packages
    are not regraded.
  - Effect on the Saves refit: training used 2023-24 starters from the
    boxscores, so the frozen model is unchanged; its 2026 holdout score used
    the old flags for 10 team-games.
  - Open: review the Saves model inputs (opponent ID as a number, constant
    `start_prob`), and goalie inputs for Points and team goals now that 2025
    has a holdout.
- **Saves review (2026-11-01, operator: "Yes, review Saves"; read-only,
  scratch `tmp/p2_41_saves_review.py`).**
  - Production on 2026 settled starters (404 goalie-games, 29 slates
    10-01..10-31, latest pregame prediction): correlation with saves 0.10,
    MAE 5.65, Poisson log loss 3.776. A flat league mean scores 5.19 / 3.416;
    a team-shots baseline (mean of the team's shots-against rate and the
    opponent's shots-for rate, shrunk to last season, times 0.90) scores
    correlation 0.28, MAE 5.10, 3.386. Production is worse than predicting
    the average for every goalie.
  - Overconfident: lines priced 0-20% Over hit 23.3% (1,703 rows, predicted
    5.8%); 80-100% priced lines hit 77.4% (predicted 85.9%). Saves vary 1.82
    times their mean, so the Poisson ladder is too narrow; with a negative
    binomial of that width production is still worse than the flat mean
    (3.476 vs 3.303) and the shots baseline is best (3.287).
  - Causes, in the export (`backend/nhl/sql/export_saves_from_denali.sql`)
    and the fitted model (`models/latest/goalie_saves/`, Poisson GLM, 2025-10-09,
    21-day holdout AUC 0.40 at 24.5 and 0.33 at 28.5):
    1. Shot volume is not a model input: the export carries team shots
       against and opponent shots for, but the fitted `feature_order` has only
       the goalie's own saves and shots faced per 60, save%, rest, home, a
       constant `start_prob`, and `opponent_id` as a number.
    2. The rolling windows skip the latest game: each window excludes its own
       row (`1 PRECEDING`) and the slate takes the prior row's window, so
       "last 5" is games t-6..t-2.
    3. Windows count dressed non-appearances (0 TOI rows), so 5/10/20 rows
       hold fewer games.
    4. Per-60 rates from relief or pulled appearances are noisy and unweighted;
       season save% is a mean of per-game rates, not saves over shots.
  - W/L is misleading here: daily Saves records (e.g. 10-31 198-62) are
    dominated by lines far from the expectation that any model wins.
  - Recommended refit (not started): expected saves = expected shots against
    (team model like the team-goals research, but for shots, which are far
    more predictable than goals: team shots-against and opponent shots-for
    rates shrunk to last season, home, rest, league level) x the goalie's
    save% shrunk to league by shots faced; negative binomial counts; trained
    on 2023-24 (complete goalie logs), tested on the now-complete 2025 and on
    2026; per-line calibration and the market as the gates.
  - Operator 2026-11-01: no model uses a calibration layer without approval
    (none given); calibration tables are measurement only. Saves was promoted
    before the 2026 season without adequate analysis (operator's note).
  - **Production Saves applies an unapproved calibration**
    (`backend/nhl/saves_shadow/core.py`, `score_frozen`): the artifact's
    isotonic map is used at 24.5 when its 21-day holdout looked better, and a
    monotone step then caps 25.5-30.5 at that value. It makes production much
    worse: 2026 log loss over all lines 1.115 published vs 0.751 raw; at 24.5
    2.068 vs 0.879. Not changed; the refit below has no calibration layer.
- **Saves refit research (2026-11-01, operator: "yes, build refit").**
  `backend/nhl/scripts/research_nhl_saves_refit.py`, output
  `artifacts/analysis/nhl/saves_refit_2026-11-01/`. Expected saves = expected
  shots against x the goalie's save rate x one fitted scale (0.965, pulled
  starts); negative binomial counts (variance 1.97 x mean); no calibration.
  - Shots against: Poisson GLM on team shots-against and opponent shots-for
    rates (shrunk to last season, last 10), the team's shots-for, the
    opponent's shots-against, home, rest, all relative to the league's shots
    per team-game so far this season (log offset, so league-level changes
    pass through). Team-games 2025 / 2026: correlation 0.37 / 0.40, Poisson
    log loss 3.229 / 3.181 vs flat 3.327 / 3.296. Shots are far more
    predictable than goals (team goals 0.16 / 0.23).
  - Save rate: previous season plus this season so far, shrunk toward last
    season's league rate by K shots; K 500 / 1000 / 2000 give the same result
    (shots dominate), K 1000 kept.
  - Starters: boxscore `starter` (2023-24 from the retained boxscores, with
    the goalie's team taken from the boxscore side because 2023-24 logs carry
    legacy raw team IDs; 2025-26 `start_flag`). Train 2023-24 (5,028), test
    2025 (2,600) and 2026 (452).
  - Saves, 2025 / 2026: correlation 0.28 / 0.31, MAE 5.32 / 4.88, negative
    binomial log loss 3.385 / 3.250 vs flat 3.446 / 3.321; mean 23.75 vs
    actual 24.18 / 23.34 vs 23.79.
  - 2026 graded starters, same goalie-games and lines (404 x 13 = 5,252):
    log loss 0.568 refit vs 0.751 production raw vs 1.115 published; paired
    refit minus raw -182.5 x1000 (-396.7..-33.5), minus published -547.2.
    Better at every line 18.5-30.5. Against the market (433 rows with a
    two-sided quote): refit 0.692 vs market 0.690, +1.6 (-29.6..+30.4), level.
    Reliability (measurement only): 0-20% bin 14.2% vs 12.4% actual, 40-60%
    49.8% vs 54.6%, 60-80% 69.0% vs 75.3% (a small lean to Under remains).
  - Before any production use (operator decisions): live feature path (team
    shots from the skater logs as the Points exporter builds them, goalie
    save rate from the now-complete goalie logs), frozen artifact with
    identity and rollback, live parity, removal of the unapproved
    calibration, and whether to start without a shadow period. The goalie
    starter is still unknown pregame (`UNKNOWN_NO_AUTHORIZED_PREGAME_STARTER_SOURCE`);
    predictions stay conditional on the named goalie starting.
- **Frozen and parity-checked 2026-11-01 (operator: "Yes, freeze refit"; not
  in production).** One module, `backend/nhl/saves_refit_model.py`
  (`NHL_SAVES_SHOTS_X_SAVE_RATE_V1`), builds features for training, freeze
  and live scoring. `backend/nhl/scripts/freeze_nhl_saves_refit.py` wrote
  `artifacts/analysis/nhl/saves_refit_2026-11-01/frozen_2026-11-01/`
  (training team-games and 5,084 starters 2023-24 as CSV with SHA-256,
  artifact `dd87bdc1…`, contract identity `14998530…`, scale 0.965, variance
  ratio 1.97, calibration NONE). Two refits and the frozen artifact identical
  on 3,052 holdout starters (PASS). Holdout 2025 / 2026: negative binomial
  log loss 3.386 / 3.250 vs flat 3.445 / 3.320, mean 23.73 vs 24.18 / 23.34
  vs 23.79.
  - Live parity (`backend/nhl/scripts/parity_nhl_saves_refit.py`, research
    login, one read-only snapshot; output `saves_refit_2026-11-01/parity/`):
    2026-11-01, the 27 goalies of production's morning Saves input; 0
    invalid, no missing team or save-rate input, ladders monotone, 1 goalie
    with no prior shots (league rate). Expected saves 19.1-28.5. Side flips
    vs production by line 18.5..30.5: 2, 4, 7, 5, 13, 11, 4, 3, 3, 3, 0, 0,
    0. Replay of 2026-10-31 (20 starters) through the live path equals the
    freeze-path predictions (max difference 4e-15).
  - Production's calibrated 24.5 takes only three values on the slate
    (0.000, 0.070, 0.417): half the goalies are priced 0% to exceed 24.5. The
    refit spans 0.19-0.69 by matchup.
  - Tests: `backend/nhl/tests/test_saves_refit_model.py` (strict-prior team
    and save-rate inputs, league level from earlier dates only, monotone
    ladder, no calibration).
  - The frozen folder is under git-ignored `artifacts/`; committing the
    artifact and contract needs operator authorization (`git add -f`), as
    for the Points artifacts.
  - Open for the operator: cutover (wire the module into the daily Saves
    lane and the prediction-only Saves packages that grading reads,
    retire the unapproved calibration, Phoenix V2 as rollback), and whether
    to start without a shadow period.
- **Cut over 2026-11-01 (operator: "yes, cut over"; no shadow period).**
  `backend/nhl/saves_production.py` selects the production Saves model for
  both paths (`PRODUCTION = SHOTS_X_SAVE_RATE_V1`; rollback `PHOENIX_V2`):
  - Daily lane: `score_nhl_saves_with_lineage.py` scores the run's Saves input
    with the refit from read-only history (research login), writes the same
    `saves_predictions.csv` layout, binds lineage and reports fitted-model
    evidence (family `saves_refit`, components: selector, module, frozen
    contract and artifact); `cli.py` loads `nhl.predictions` with those labels.
  - Prediction-only packages (graded): `prediction_only.core.publish_saves`
    scores with the refit through the observer's DSN (`dsn=` passed by
    `nhl_prediction_only_common.observe`); rows carry model
    `NHL_SAVES_SHOTS_X_SAVE_RATE_V1`, `raw_prob_over` = `prob_over`;
    `run_metadata.saves_model` records the identity, artifact SHA, history
    snapshot and calibration NONE. Phoenix fixture checks run only on the
    rollback path. The unapproved isotonic 24.5 map is no longer used.
  - All-candidate export labels daily Saves rows `saves_refit /
    shots_x_save_rate_v1` from 2026-11-01 (`SAVES_REFIT_START`).
  - Dry runs on 2026-11-01: the lane script on the morning run's input (27
    goalies) writes the production column layout and equals the parity run
    exactly; the prediction-only scorer on the FINAL_PREGAME snapshot gives
    351 rows (27 x 13), refit labels, no calibration (refit mean expected
    23.04 vs Phoenix 22.11).
  - Tests: `test_saves_production.py` (selection and rollback labels, long
    rows without calibration, frozen identity, lane layout with lineage) and
    `test_saves_refit_model.py`.
  - First natural use: daily run `nhldaily_20261102T001453851725Z_74ffe1ba`
    (slate 11-01, 5 goalies): the Saves fitted-model evidence names
    `NHL_SAVES_SHOTS_X_SAVE_RATE_V1` (`saves_refit / shots_x_save_rate_v1`),
    and the 8rain export used that prediction file (same SHA-256).
  - October month-end, refit vs published on the same 5,252 settled
    starter-lines (404 starters; `month_end_model_evaluation_2026-10.md`):
    log loss 0.568 vs 1.115, W-L 3677-1575 vs 3585-1667, largest band miss
    14.1 vs 36.6 points (Phoenix's isotonic 24.5 map gave Unders 98% that won
    62-68%). Open finding, not fixed: the refit runs low, 23.35 expected vs
    23.79 actual saves (10-01..15 23.36 vs 23.45; 10-16..31 23.33 vs 24.21),
    so Overs win above their confidence and near-even Unders at 21.5-25.5 lose
    7-14 points more than predicted. A level change is a model change (no
    calibration layer); revisit with November's starters.
  - **Level diagnosis and candidate fix (2026-11-21, operator: "Fix the
    level"; research only, production unchanged).** `tmp/saves_level_diag.py`,
    `tmp/saves_level_fix_test.py` (research login, read-only). The shortfall
    is in shots against, not save rate: expected team shots against vs
    actual 27.2 vs 27.7 (2025), 27.0 vs 27.3 (2026 Oct), 26.9 vs 27.5 (Nov
    1-19); save rate runs slightly high (Nov 0.896 vs 0.894), which offsets a
    little. Candidates, tested on 2026 (Oct 452, Nov 263 starters):
    - S, scale refit on 2025 only (walk-forward; shots model unchanged):
      scale 0.9653 -> 0.9846. Expected vs actual saves Oct 23.81 vs 23.66,
      Nov 23.75 vs 23.72; count log loss 3.2978 / 3.3492 vs V1 3.2991 /
      3.3513. Nov two-sided lines (261, 188 starts) vs market no-vig:
      +0.2 x1000 [-15.9, 17.2] vs V1 +6.9 [-14.5, 29.0]. W/L at edge >= 0:
      all lines 111-101 (52.4%, breakeven 51.8%) vs V1 111-115; two-sided
      98-85 vs 104-107; Overs now 24-26 vs 6-9. The P2.51 Under band (fair
      -133 to -300, edge 4+) shrinks: 22-11 then 13-11 vs V1 42-26 then 22-16.
    - R, full refit on 2023-25: fixes less (Nov 23.44, +3.9 vs market).
    - Spread is about right (variance ratio 2025 1.95, 2026 1.72-1.84 vs
      1.97 fitted). Recomputed V1 matches published probabilities (max
      difference 0.001).
    - Not in production: S needs a frozen V2 artifact with identity and
      rollback, parity and the operator's approval. If adopted, the P2.51
      Under band must be re-derived for S (it was found on V1's low level).
  - **Promotion-rule stress test of S (2026-11-21, operator: "begin").**
    `tmp/saves_rescale_stress.py`. Governed grades: latest reconciliation
    `graded_saves.csv` per slate, SETTLED actual starters, every line
    18.5-30.5, ties dropped; 8,541 starter-lines, 657 starts. Live 11-01..19:
    V1 is production's own `expected_saves` (recomputed probabilities equal
    published to 3e-15) and S is the same x 0.9846/0.9653 (S changes only the
    scale), so pairing is exact. October and the 11-01 games graded from
    Phoenix: V1 and S rescored from strict-prior database features
    (retrospective; current database values).
    - Paired S - V1 x1000, slate-clustered bootstrap 5,000: all 2026 log loss
      -3.44 [-5.71, -1.25], Brier -1.67 [-2.60, -0.77] (A2 holds). Live Nov
      log loss -3.20 [-7.64, +0.19], Brier -1.65 [-3.42, -0.26]; retro Oct
      -3.60 / -1.69, both excluding zero.
    - Weeks (Sun-Sat): S better on both scores in all 8 (A3 holds).
    - A4 line-and-side: no segment worse by more than 2 Brier points; the
      worst is 30.5 +0.78 (n 657), from the far tail where 2026's narrower
      spread already overstated Overs (hit 0.139, V1 0.153, S 0.170). Tiers
      (expected shots, save rate, regular vs low-volume starters): none
      worse; low-volume starters even (-0.63 Brier [-3.51, 2.36]).
    - Side flips: 288 of 8,541 (3.4%), mostly 22.5-24.5 (up to 10% of a
      line), Under to Over.
    - Not done: A1 shadow period (operator decision), A5 reproducible freeze
      with identity and rollback, A6 live parity.
  - **Ladder vs market and re-test on quoted lines (2026-11-21, operator:
    "Rebuild and re-test"; research only).** The 18.5-30.5 ladder was carried
    over from last season. Lines the books quote (Oct-Nov, latest pregame
    observation before each game, standard and alternate): your books
    BetOnline/Novig/Pinnacle 17.5-39.5, about 28% above 30.5 (1,713 of 4,809
    quoted starter-lines); all books 3,303 of 9,048 outside the ladder.
    `tmp/saves_ladder_retest.py` scores V1, S and Sw (S plus a walk-forward
    variance ratio from earlier 2026 weeks: 1.42-1.69 vs 1.97 fitted) at every
    quoted line from governed outcomes and expected saves. Your books:
    - All quoted lines, paired vs V1 log loss x1000: S -0.32 [-2.85, 2.21],
      Sw -0.78 [-3.46, 1.77]; neither passes A2 at this level.
    - Inside 18.5-30.5: S -2.36 [-5.81, 0.84]. Above 30.5: S worse, +3.39
      [0.97, 5.88], Brier +0.92 [0.46, 1.39]; Sw +1.45 (n.s.).
    - Shape, not only level: every model is too wide. Low lines (19.5-24.5)
      Over hit 0.51-0.61 vs S 0.46-0.54; high lines (31.5+) Over hit
      0.045-0.079 vs V1 0.059-0.106. Raising the mean helps the low lines and
      hurts the high ones; narrowing helps the high lines.
    - Against market no-vig (862 two-sided lines, 560 starts): V1 +3.93, S
      -0.72, Sw +0.51 x1000, all intervals about +/-11 (level with market).
    - Decision pending: S is not frozen. The ladder is not extended in
      production (V1 overstates Overs above 30.5, so extending now would
      add false Over edges). Next candidate: fit the count distribution's
      spread (and shape) together with the level, walk-forward, scored on
      quoted lines.
  - **Level and spread fitted together (2026-11-21, operator: "Fit spread
    and level"; research only).** Cause of the wide spread: about 5% of
    starts end with the starter pulled (ice time under 50 minutes); those
    games are low and scattered (variance ratio about 3.6) and inflate V1's
    single ratio (1.97; complete games alone about 1.5 in 2025, 1.33-1.40 in
    2026). `tmp/saves_mixture_test.py` (M) and `tmp/saves_mixture2_test.py`
    (M2), every parameter fitted on the 2025 season only, tested on 2026:
    P(over) = (1-pi) NB(complete) + pi NB(pulled), pi 0.0517; pulled mean
    0.434 x base, ratio 3.57; complete ratio 1.48; base = expected shots
    against x shrunk save rate (V1 inputs). M2 complete mean 1.194 + 0.966 x
    base (2025 OLS; 2026 actual-on-predicted slope is 0.79, 2025 0.92).
    Paired M2 - V1 x1000 (slate bootstrap 5,000):
    - Governed ladder 18.5-30.5 (8,541): log loss -6.35 [-10.51, -2.10],
      Brier -2.83 [-4.66, -1.02]; live Nov -6.73 [-14.94, -0.04]; better in
      7 of 8 weeks; A4 worst 30.5 UNDER +0.54.
    - Quoted lines, your books (4,809): -1.93 [-6.11, 1.84], Brier -1.05
      [-2.96, 0.65]; better in the last 4 weeks; A4 28.5 UNDER +2.21 (over
      the 2-point limit). Above 30.5 still worse than V1, Brier +0.42 [0.14,
      0.67]: Overs at 28.5-33.5 hit 0.174 / 0.079 vs M2 0.208 / 0.107 (2026's
      complete-game spread is narrower than 2025's).
    - Quoted lines, all books (9,048): -2.84 [-6.42, 0.31]; inside the old
      ladder -4.85 [-9.87, -0.12].
    - Against market no-vig: M2 -2.84 (your books, 862) and +0.30 (all
      books, 1,293), intervals about +/-12; level with the market.
    - M2 beats M on every spine (your books -0.90 [-1.49, -0.30]).
    - Status: best candidate, not frozen. It passes route A2-A4 on the
      model's ladder but not on quoted lines (A2 intervals reach zero; one
      A4 segment over the limit).
  - **M2 shadow started (2026-11-21, operator: "Shadow M2").** Route A,
    deciding level: lines quoted at BetOnline/Novig/Pinnacle. Frozen by
    `backend/nhl/scripts/freeze_nhl_saves_mixture_m2.py` (2025 season, 2,612
    starters, 135 pulled; two fits identical; identity `2c0a0d1c…`; equals the
    research fit). `backend/nhl/saves_mixture_shadow.py` captures a package
    per production Saves prediction-only run (same run_id, lines 14.5-39.5)
    from the Saves observer, non-blocking; first slate 2026-11-22.
    `backend/nhl/scripts/grade_nhl_saves_m2_shadow.py` grades it. Retrospective
    check of the grader (`--recompute`, 11-02..11-19, V1 packages only):
    ladder -7.21 [-15.24, -0.04]; your books -3.95 [-10.78, 0.83], Brier
    -1.96 [-5.07, 0.17]; vs market V1 +14.4, M2 +3.85 (417 lines); W/L at
    your books' best price, side with positive edge: V1 164-201 (-$514 at
    $10), M2 199-180 (+$15); two-sided V1 151-176, M2 152-129 (+$122).
    Contract: Comprehensive Daily Capture Contract, "Saves M2 shadow". Tests
    `backend/nhl/tests/test_saves_mixture_shadow.py`.
    - Review: weekly from Sunday 11-29 (first full week 11-22..11-28) and at
      month-ends; route A needs 4 weekly evaluations (earliest 2026-12-20),
      2,000+ paired quoted lines, both intervals excluding zero, 3 of the
      last 4 weeks better, no A4 segment over 2 Brier points. Not in the
      weekly evaluation report yet (run the grader with `--start 2026-11-22`).
  - **High shots-against defenses and Unders (2026-11-21, operator: "a way
    to identify defenses that allow shots against at a high rate to
    understand under is not a good prediction"; research only).**
    `tmp/saves_defense_shots.py`, `tmp/saves_defense_persistence.py`, 657
    graded 2026 starters, M2 expected saves. Not supported so far:
    - The model already carries the defense (team shots against shrunk to
      last season, last 10, opponent shots for). Top quarter of strict-prior
      shots against: actual vs expected shots 29.5 vs 28.9, saves vs M2
      +0.0; on your books' quoted 20.5-27.5 lines Over hit 0.501 vs M2 0.494.
      Same for last-10 and opponent shots-for tiers (no tier off by more than
      about 1.5 standard errors).
    - Team outliers (saves minus M2): SJS +2.7 (SE 1.3), PIT +2.1 (1.5), STL
      +1.9 (1.1); WSH -2.1, SEA -2.2. With 32 teams about 1-2 such are
      expected by chance, and a team's earlier misses do not predict the next
      game (season-to-date miss vs next miss: correlation -0.10; last 5:
      -0.02). No flag added; recheck the team table at month-end (about 20
      starts per team now).
  - **Same question for SOG and Points (2026-11-21, operator: "check under
    for points and shots when playing teams with a high shots allowed
    stat"; research only).** `tmp/skater_unders_vs_leaky_defense.py`,
    `tmp/skater_unders_vs_leaky_defense_2.py`: governed weekly-evaluation
    rows, each model window labelled, opponent's strict-prior shots against
    per game (season-to-date shrunk to last season) relative to the league,
    quarters fixed on all 2026 team-games (cuts 0.984 / 1.015 / 1.049).
    Gap = (Over hit - model P(over)) against the leakiest quarter minus the
    other three, points, game-clustered bootstrap:
    - SOG HGB V1 10-25..11-14 (146 games): +0.5 [-1.4, 2.3], two-sided +0.3;
      leaky-quarter Unders 2338-559 (80.7%) at 81.4% confidence. V2
      11-15..11-19 (33 games): +5.1 [0.8, 9.7], Unders 542-146 (78.8%) at
      82.2%. SOG already has `opp_sa_10` as an input; the longer V1 window
      shows nothing, so V2's week is watched, not acted on.
    - Points G+A 8cda6061 11-01..11-14 (99 games): +2.0 [-1.0, 5.2] (rises
      across quarters -1.5 / +0.3 / +1.3 / +1.9), two-sided +3.7 [-1.4, 9.2].
      Current refits 11-15..11-19 (33 games): +5.6 [1.4, 10.0]; two-sided
      +9.0 [1.9, 16.4], leaky-quarter Unders 250-99 (71.6%) at 79.8%.
    - The Points model has no opponent input (own scoring rates only). The
      11-01 search found the same direction on the 2025 holdout (weakest-
      defence fifth actual/expected 1.10) but opponent goals-against inputs
      and multipliers were noise-level (intervals included zero). Opponent
      shots allowed as the input has not been tested.
    - Own team and both teams (operator: "especially when two poor defenses
      ... play each other"; `tmp/skater_unders_both_leaky.py`; leaky = team
      shots against above the median of 2026 team-games, 1.015 x league).
      Gap vs the rest, all predictions / two-sided:
      - Both leaky: SOG V1 +1.2 [-1.3, 3.6] / +0.6 (21 of 146 games); SOG V2
        +4.5 [0.9, 8.5] (6 of 33 games); Points 8cda6061 +1.0 [-2.5, 4.4] /
        +2.1; current Points +2.6 [-0.9, 5.8] / +5.8 [0.9, 10.4] (6 games).
        Same direction in every window, significant only in the short
        current windows on few games; the top-quarter-both subgroup flips
        sign in the older windows (2-7 games).
      - Own team leaky alone: no effect (SOG V1 +0.8 [-0.9, 2.5]; Points
        8cda6061 -2.2 [-4.6, 0.2], Unders slightly better).
      - Reading: the driver, if any, is the opponent (Points has no opponent
        input); a both-leaky game adds a little on top. Not acted on.
    - Raw running stat, both teams 29+ (operator: the raw shots-against stat
      runs 21.6 to 31.5; "if two teams are playing and both have a running
      stat of 29+ sa there should not be an under"). `tmp/skater_unders_raw_sa29.py`:
      team mean shots against over its 2026 games before this one (5+
      games; spread SD 2.59 vs 1.36 for the shrunk rate, correlation 0.90,
      so the earlier quarters held mostly the same teams). 14 games
      10-26..11-19 had both teams at 29+. Unders, over-hit minus model:
      SOG V1 (10 games) 777-170 (82.0%) at 81.9% confidence, -2.0 [-4.6,
      0.6]; SOG V2 (4) 299-76 at 82.2%, +3.4 [-1.1, 8.1]; Points 8cda6061 (5)
      464-59 at 87.7%, -1.1 [-6.0, 4.0]; current Points (4) 351-61 at 88.0%,
      +3.5 [0.7, 6.3]. Opposite signs between the older and newer windows
      on 4-10 games each: no consistent effect. Most Unders in these games
      are 2.5/3.5 SOG and 1.5/2.5 Points, which won 82-100% as expected; the
      near-even lines are SOG 1.5 (V1 168-79 at 67.4%, V2 61-36 at 68.5%) and
      Points 0.5 (113-50 at 70.0%; 81-43 at 71.1%). Prior ice time does not
      separate them (no band consistent across windows). Recheck at
      month-end; not acted on.
    - **Correction, by line (operator: "there is no reasonable approach that
      holds up for under grading at similar w/l when playing against a team
      that allows a higher rate of shots").** The earlier tables pooled all
      lines; the 1.5/2.5 Points and 3.5 SOG Unders win 88-98% everywhere and
      hid the effect. By the opponent's raw running shots against (29+ vs
      under 27.5), game-clustered bootstrap, (over hit - model) difference:
      - Points 0.5: Under win% 69.8 vs 74.8 (8cda6061, 95 games), +8.4 [2.3,
        13.9]; 67.8 vs 75.5 (current, 33 games), +10.3 [2.3, 18.7]. Model
        confidence is flat (71-72% in every band): the Points model has no
        opponent input. Over hit at 0.5 rises 31.5 / 29.7 / 37.6 / 40.0%
        across <26 / 26-27.5 / 27.5-29 / 29+ while the model stays 34.7-34.9%.
        Points 1.5: +3.2 [0.1, 6.5] and +3.3 [-2.1, 9.2].
      - SOG: V1 (141 games) follows it: model P(over) at 1.5 rises 40.2 ->
        44.3% with the opponent and over hit 41.1 -> 43.0%; gap -1.9 [-5.0,
        1.1] at 1.5, -0.7 at 2.5. V2 (current, 33 games) does not keep up:
        +6.2 [0.1, 12.2] at 1.5, +5.5 [-0.2, 11.6] at 2.5.
      - Confirmed defect: Points Unders at 0.5 (and likely 1.5) against
        high shots-against opponents. Candidate fix (not built): the
        opponent's shots against as a Points input or pass-through, tested on
        the 2025 holdout and 2026 by line, against the 11-01 goals-against
        result (noise-level). SOG V2: watch with V1's response as the
        reference.
    - **Opponent shots allowed tested for Points 0.5 (2026-11-21, operator:
      "Test the input"; scope set by the operator to Points 0.5 only, the
      line paper-traded; 1.5 and 2.5 excluded).** `tmp/points_opp_sa_test.py`
      (2025 holdout, production goals + assists recipe fit on 2023-24) and
      `tmp/points_opp_sa_live.py` (2026 governed production rows; production
      P(over 0.5) is exactly Poisson in expected points, so mu = -ln(1-p)).
      Opponent shots against per team-game, strict prior, over the league's
      level so far: raw running mean (5+ games), last 10, shrunk.
      - 2025 holdout (47,023 rows), paired log loss x1000 vs baseline: as
        tree inputs +0.10 / -0.01 / +0.13 (raw / l10 / all three); as a
        pass-through expected points x rel^b (b fitted on 2023-24: raw 1.130,
        l10 0.674, shrunk 1.492): -0.07 [-0.74, 0.57], -0.32, -0.36, all
        spanning zero. The effect exists but is small in 2025: 29+ opponents
        Over hit 0.360 vs model 0.340 (pass-through 0.366, -1.81 [-3.32,
        -0.21]); under 27.5 hit 0.339 vs 0.339 (pass-through 0.323, +0.93
        [-0.06, 1.98]). Tier check: no tier significantly worse; early-season
        star forwards +4.83 [-3.39, 13.84] (n 345).
      - 2026 live, same b unchanged, new - production: raw pass-through
        8cda6061 (14 slates, 3,502 rows) -2.68 [-4.94, 0.23], two-sided -2.23;
        current refits (5 slates, 1,180) -3.53 [-5.04, -2.13], two-sided
        -4.72 [-7.75, -2.09]. Shrunk pass-through -2.37 [-4.05, -0.25] /
        -3.36 [-5.31, -1.60]; last 10 -0.87 / -0.73 (n.s.). Production runs
        high against stingy opponents too (under 27.5: hit 0.307 vs 0.348)
        and the pass-through lowers it; against 29+ it moves 0.349 -> 0.376
        (hit 0.400), closing about half the gap. Side flips at 0.5: 91 of
        3,502 and 33 of 1,180.
      - Reading: a real but modest correction; it helps clearly on 2026 and
        is neutral on 2025. Not adopted; a pass-through on the model's
        expectation is a model change needing operator approval (it adds an
        input; it does not re-map probabilities).
      - Station-level check (operator example CHI @ CGY 11-21, both 29+: Points
        Under 0.5 2-3 on the day). `tmp/station_unders_by_matchup.py`
        reproduces the Points Under 0.5 search (fair -300..-133, edge 4-6,
        best price at BetOnline/Novig/Kalshi/Pinnacle) for 11-01..11-20:
        neither 29+ 29-23 (55.8%, model 64.4%), own 29+ only 11-8, opponent
        29+ only 15-5, both 29+ 5-7 (6 games). At any positive edge: both 29+
        43-26 (62.3%), neither 97-85 (53.3%). Too few bets to separate
        matchups (operator: "I would likely not have enough paper trades to
        make a conclusion from either way"); the clearer pattern is that the
        Under search wins about 8 points below the model's probability in
        every matchup group. SOG 1.5 quotes are not in this price source
        (`production_quotes` carries Points only); not run.
      - **2025 replay (operator: "replay 2025").** `tmp/points_under05_replay_2025.py`:
        production goals + assists recipe trained on 2023-24, every 2025
        player-game out of sample; 2025 daily prop snapshots (about 7 pm ET,
        unstarted events, 124 slates; regions us,us2 only, so of the
        operator's books only BetOnline; Novig, Pinnacle/bet105, Kalshi and
        Bookmaker were not requested). Matchup by raw running team shots
        against (5+ games).
        - Station search (Under 0.5, fair -300..-133, edge 4-6), BetOnline:
          neither 29+ 61-55 (52.6%), own 29+ only 50-32 (61.0%), opponent 29+
          only 50-38 (56.8%), both 29+ 22-21 (51.2%; 32 games), breakeven
          59-60%, model 64-65%. Season 206-158 (56.6%), -$219 at $10. Best
          price all books: both 29+ 30-23, opponent only 81-51 (61.4%),
          neither 91-77; season 298-226, -$277.
        - Calibration on every priced player-game, Over hit vs model
          (BetOnline view): neither 0.479 vs 0.448 (+3.1), own only +2.9,
          opponent only +4.8, both 29+ 0.498 vs 0.430 (+6.8, n 821). All
          books: +2.9 / +3.4 / +5.0 / +7.0. The model under-rates Overs for
          priced players everywhere, about twice as much when both defenses
          are leaky.
        - Reading: the operator's sense holds in the calibration (both-leaky
          games are the worst group), but the search loses in every matchup;
          dropping both-29+ games would remove 43 of 364 bets and not fix it.
          The larger defect is the general Over under-rating for players the
          books price.
      - **Why (2026-11-21, operator: "Investigate it").**
        `tmp/points_holdout_2025_dump.py`, `tmp/points05_overrating_diag.py`.
        - 2025 holdout level: unpriced player-games actual/expected points
          0.999 (35,610); priced 1.111 (11,413), P(point) hit 0.493 vs 0.454.
          Scaling priced expected points by 1.111 gives 0.488, so it is level,
          not shape. Same in every probability band, position, ice-time band
          and month; larger where shrinkage pulls the season rate down most
          (+5.5 vs +1.8 points). The book's choice to price a player carries
          information the model lacks.
        - 2026 live, two-sided priced lines: 8cda6061 hit 0.418 vs 0.414,
          current refits 0.435 vs 0.411. The priced-level gap is smaller
          (production trains on 2023-25).
        - Disagreement with the market is the main defect. BetOnline two-
          sided 2025 (10,353 lines): model 8+ points below market no-vig ->
          hit 0.485-0.492, model 0.348-0.400, market 0.497-0.503; 8+ above ->
          hit 0.338, model 0.498, market 0.399. Log loss model 0.6796 vs
          market 0.6721; the best logit blend weight on the model is 0.005.
          2026 governed two-sided: 8cda6061 0.6352 vs 0.6298 (weight 0.086),
          current 0.6412 vs 0.6345 (0.044); model 8+ below -> hit 0.371 /
          0.437 vs model 0.304 / 0.338 vs market 0.413 / 0.449; 4+ above -> hit
          0.403 / 0.466 vs model 0.498 / 0.509 vs market 0.436 / 0.450.
        - Reading: for Points 0.5 the model is not at market parity, and its
          disagreements with the market (the station's Over and Under edges)
          are mostly model error; the market is right in both directions.
          Not changed.
      - **SOG 1.5, same check (operator: "Check SOG 1.5").**
        - 2026 live, governed two-sided 1.5 lines (`tmp/sog15_model_vs_market_2026.csv.gz`;
          market cache through 11-16): V1 10-25..11-14 (2,224 lines) model
          - market log loss -4.3 [-9.9, 1.4], best blend weight on the model
          0.667. Extremes go to the model: 12+ above market hit 0.757, model
          0.760, market 0.577; 12+ below hit 0.337, model 0.305, market 0.460.
          Moderate gaps lean to the market: 4-12 above hit 0.598 / 0.600,
          model 0.646 / 0.682, market 0.589 / 0.586. V2 (2 slates, 133
          lines) -14.2 [-33.8, -6.9], too few to read.
        - 2025 replay (`tmp/sog15_replay_2025.py`): V2 recipe fitted on 2024
          only (production trains on 2024-25), every 2025 player-game out of
          sample, runs low (1.496 vs 1.549 shots). BetOnline two-sided (5,522)
          +4.2 [1.0, 7.5], weight 0.250; all books (9,356) +3.4 [1.0, 6.0],
          weight 0.282; at 8+ gaps either way the market is right.
        - Reading: SOG 1.5 is near market parity live (V1 slightly better,
          interval reaches zero) and its largest disagreements have been
          right in 2026; the 2025 replay, on a one-season fit, trails the
          market. Points 0.5 trails the market in both seasons.
      - **Points 0.5 toward market parity (2026-11-21, operator: "get the
        points model to parity"; research only).** Yardstick: model - market
        log loss on two-sided 0.5 lines (2025 BetOnline 10,353 lines; 2026
        Oct `market_2026` 2,012 lines), plus paired log loss on every 2025
        player-game. Baseline (production goals + assists recipe, train
        2023-24): +7.55 [5.22, 9.95] vs market on 2025.
        - Where the market departs (`tmp/points_parity_diag.py`): market well
          above the model on short-history players (72 vs 95+ career games
          in the frame, less PP time): hit 0.482, model 0.391, market 0.494;
          well below on long-history players, more PP time, more defensemen:
          hit 0.428, model 0.465, market 0.423.
        - Rate construction (`tmp/points_parity_candidates.py`): shrink K
          20/10, last-season weight 0.6-0.75, trend inputs: all vs baseline
          -0.06 to -0.29 (intervals reach zero); vs market +6.84 to +7.26.
        - Level vs information: scaling priced expected points x1.08-1.11
          gives +4.55 to +4.88; an in-sample logit refit +4.4. About 3 points
          are level, the rest is information the market has.
        - Tonight's projected line (NHL.com captures, 12 slates, 1,702
          two-sided lines; `tmp/points_lineup_role_gap.py`): F1 hit 0.615,
          model 0.533, market 0.546; F2 0.469 / 0.438 / 0.459; D2 0.262 /
          0.333 / 0.343; D3 0.266 / 0.309 / 0.336. Neither prices the line
          fully. No PP units in the captures.
        - Role stand-in with history (`tmp/points_role_proxy.py`): previous
          game TOI rank within team position, last-3 rank, previous PP TOI,
          top-5 PP share over 3. 2025 all rows -1.45 [-1.99, -0.95] vs
          baseline (largest Points input gain found); vs market +7.55 ->
          +5.36 [3.30, 7.37]. 2026 Oct (`tmp/points_role_proxy_2026.py`,
          train 2023-25, 15 slates): baseline +4.71 [-1.85, 9.88], role
          +4.33 [-0.67, 8.47], role - baseline -0.39 [-2.44, 1.93].
        - Status: not at parity. Best candidate (role stand-in) closes about
          2 of 7.5 on 2025 and is neutral on October 2026. Open: tonight's
          actual line (captures from 11-06 only), the priced-player level,
          and the MLB-style market blend (a calibration layer: needs
          approval).
        - **Line-role input built and shadowed (2026-11-21, operator: "Build
          line-role input").** Refined sets (`tmp/points_role_refine.py`):
          R2 (stand-in + even-strength rank + share of team PP time) best on
          2025, -1.92 [-2.55, -1.30] vs baseline, no tier worse (defense
          -2.23, early season -2.35); October 2026 +0.20 [-2.34, 2.90]. Frozen
          with season-reset history so live and training match
          (`freeze_nhl_points_role_shadow.py`, identity `18b39443`): 2025 vs
          production -1.07 [-1.50, -0.64] at 0.5, -0.69 at 1.5, -0.21 at 2.5;
          vs BetOnline (10,353 two-sided): production +5.76 [3.68, 7.91],
          role +4.35 [2.12, 6.47]. Live shadow from 11-22
          (`points_role_shadow.py`, hooked after each production Points
          capture, non-blocking); grader `grade_nhl_points_role_shadow.py`.
          Pipeline check on 11-16..11-19 captures rescored into `tmp/`:
          1,000 player-games, role - production +0.47 [-4.55, 2.39].
          Tests `backend/nhl/tests/test_points_role_features.py`.
          Not at parity: the shadow narrows the gap; tonight's projected line
          remains the larger untested input (captures since 11-06).
        - **Market blend test (2026-11-22, operator: "test adding market to
          model").** Research only; nothing changed in production, the
          station or the upload (no calibration layer without approval).
          Blend: logit(p) = w x logit(model) + (1 - w) x logit(market no-vig).
          Station CLV columns decoded from row data: Fair - Fair Delta is the
          market no-vig at bet time minus the price paid (matches our market
          captures, corr 0.85).
          - Actual 2026 station bets to 11-21 (`tmp/market_blend_test/station_bets_blend.py`;
            model = station No-Vig, market = at bet time). Won / model / market:
            Points 0.5 Under (316, -$206) 55.1 / 66.8 / 57.1; Points 0.5 Over
            (154, -$143) 51.9 / 64.6 / 54.6; SOG 1.5 Over (315, -$45) 58.4 /
            66.4 / 57.3; SOG 1.5 Under (141, +$233) 63.8 / 64.7 / 52.4; SOG 2.5
            Under (56, +$86) 69.6 / 70.4 / 58.4; SOG 2.5 Over (58) 44.8 / 53.9 /
            44.0. The market is closer on Points and on Overs; the model is
            closer on SOG Unders (log loss 0.6436 vs market 0.6743 at 1.5).
            Keeping only bets whose blend still beats the price: Points Under
            w 0.25 188 kept -$65 (dropped 128, -$140), w 0 28 kept +$31;
            Points Over w 0.25 78 kept -$9 (dropped -$134); SOG 1.5 Over w
            0.25 216 kept +$38 (dropped 99, -$83); SOG Unders any w < 1 drops
            winners. Selection only: bets the blend would add are not in the
            station file.
          - 2025 Points 0.5 replay, BetOnline two-sided 10,353
            (`points05_2025_blend.py`): log loss best at w 0.1 / 0 (0.6721 vs
            model 0.6796). Under search 206-158 -$219 at w 1, 55-40 -$16 at
            w 0.5; Over search 13-11 +$15 at w 1, none at w <= 0.5.
          - 2026 full replay of Points 0.5 searches on every priced governed
            line (`searches_2026_blend.py`, latest pregame prediction and
            price): Under station rule 109-77 -1.7% at w 1, 17-10 at w 0.25;
            Over station rule 57-31 +14.6% at w 1 while the actual station
            Overs went 80-74 -9.2%. The replay and the morning execution
            disagree on Points Overs (prediction and price timing); not
            resolved. SOG has no two-sided market in our captures
            (production_quotes carries player_points only), so SOG used the
            station's market only.
          - Reading: one weight does not fit every line. Points (both sides)
            and SOG Overs: the market is the better forecaster and a low
            weight on the model (about 0-0.25) cuts the losses, consistent
            with the earlier fits (Points 0.005-0.09). SOG Unders: the model
            beats the market; blending would drop the winners. Open: whether
            to apply a lane-specific blend to the upload or the station
            weighting (needs operator approval).
          - Operator (2026-11-22): SOG performs as reported over time; the
            problem is the Points model, and the blend acts as a filter.
        - **Points 0.5 gap: filters, ranking and linemates (2026-11-22,
          research only; nothing changed).**
          - Station filters (`tmp/market_blend_test/points_filter_proxies.py`,
            2026 station bets to 11-21): on Points, station Edge tracks the
            model - market gap (corr 0.85), so the Edge cap already acts as
            market influence. Under by Edge: 4-6 -2.3%, 8-10 -10.3%, 10-14
            -10.8%, 14+ -8.9%; win rate follows the market. Inside the search
            settings Under 42-31 -$19, Over 41-34 -$26; outside them Under
            -$187, Over -$117 (Over Edge 0-4: 17-28 -$174). Over in-search by
            month: Oct +2.8%, Nov -16.9% (12-12). The blend kept no profitable
            Points group beyond Under market-only (28 bets, +$31).
          - Model vs market (`points_gap_diag.py`): outcome on logit(model) +
            logit(market) gives model 0.17 (se 0.09) / market 0.97 on 2025
            (10,353), model 0.07 (se 0.09) / market 1.10 on 2026 (4,412).
            Where they disagree, the result lands on the market (2026 model
            15+ below: hit 51.8, model 31.1, market 52.2). Level 3-5 points
            low in every month, position, TOI and PP group; market P(over)
            above 0.5: model 7-10 points below actual (2026 0.6-1.0 band hit
            71.3, model 61.4, market 65.5).
          - Ranking (`points_ranking_diag.py`, 2025, production's 14 inputs):
            the inputs explain 16% of logit(market) - logit(model). The market
            leans less on last season, PP TOI, long careers and defensemen and
            more on this season, last 10 and TOI, but those differences are
            mostly not in the outcomes (z below 2). Constant +0.15 logit beyond
            the model (the level). The rest is information outside the inputs.
          - Linemate quality (`points_linemate_test.py`): tonight's projected
            line (NHL.com captures, latest before 19:35Z), linemates' points
            per game over their last 82 games (official outcomes, shrunk 30
            games), 1,393 two-sided lines, 13 slates 11-07..11-21. Forwards
            with the strongest linemates: hit 60.8, model 52.6, market 54.1,
            but the model error does not rise steadily with linemate quality
            (-6.0 / -4.6 / -8.2). Beyond the model +0.078 per sd (z 1.2);
            the market leans on it slightly (+0.016, z 2.7); defense none.
            Held-out second half (806 lines): model 0.6751, level correction
            0.6698, + linemates 0.6703, market 0.6636. Not the missing
            information on this sample; the level correction closes about
            half the held-out gap.
          - Recent-season refit (operator "Yes, test it";
            `tmp/points_recent_refit/refit_test.py`, `evaluate.py`): production
            recipe, inputs and hyperparameters refit on 2023-25 and on 2024-25
            (the 2023-24 refit reproduces production exactly), scored on live
            pregame features (latest capture per slate, 11-01..11-21, 20
            slates; earlier slates lack the component inputs) against official
            outcomes. Not a fix: the season level did not move (P(1+ point)
            2023 0.346, 2024 0.342, 2025 0.347). All 4,788 played player-games:
            actual 0.354, production 0.345, refits 0.348; refit - production
            x1000 +0.02 [-0.92, 1.03] (2023-25), +0.44 [-0.54, 1.35] (2024-25).
            Two-sided lines (2,206): actual 0.501, market 0.486, production
            0.467 (vs market +9.52 [4.47, 13.48]), refit 2023-25 0.472 (-0.46
            [-2.14, 1.21] vs production; +9.06 vs market), refit 2024-25 +1.55
            worse. The low level is not seasonal: players with a priced line
            hit 0.501 vs model 0.467, players without one hit 0.228 vs model
            0.241. The model compresses the spread between priced regulars and
            fringe players (actual 27.3 points apart, model 22.6), the same
            ranking weakness, not a level shift a refit can correct.
          - Line slot, gap closed (`tmp/market_blend_test/points_line_slot_gap.py`,
            same 1,393 lines, each half of the slates fit on the other):
            model - market x1000 +10.3; a priced-line level correction +4.4
            (58% closed); level + all slot dummies +10.6 (overfits); level + a
            top-line flag (F1 or D1) +4.0 (61%). The slot adds about 3 points
            of the gap beyond the level on this sample.
          - Top teammate out (operator 2026-11-22; `tmp/points_player_out/`):
            for each team-game, players in the team's previous lineup who did
            not play (rosters from skater_game_logs_raw TOI > 0), rated by
            points per game over 82 games (official outcomes, shrunk 30);
            top_out = one of the previous lineup's top-3 scorers missing
            (about 7-10% of team-games). Uses who actually sat (lineup news
            pregame), so it measures the information, not our capture of it.
            2025 BetOnline (10,280 lines): top-3 out and the player a top-6
            scorer: hit 55.3, model 46.9, market 49.7 (427); player below top
            6: hit 40.7, model 38.7, market 43.9 (396). The market moves with
            the missing rate (z 8.5) but the outcome beyond the model is not
            significant (z 0.4-1.2). Gap closed: 2025 second half (fit on the
            first) level 21%, + player out -1%; 2026 live (fit on 2025, 4,412
            lines) level 32%, + player out 31%. 2026 groups are small (139 /
            92) and point the other way for top-6 players. Not a gap closer.
          - Lines from shift charts, full samples (operator: "if 13 slates is
            too few then test more"; `tmp/points_lines_hist/build_lines.py`,
            `test_lines.py`). Source: nhl.shiftcharts_shifts (2025 1,036
            games, 2026 372 to 11-21) plus the 276 saved 2025 JSON games
            (`points_onice_xg_2026-11-16/shifts_2025_missing`): every 2025
            regular-season game. Per player-game: shared ice time gives the
            top-2 forward linemates (top D partner for defense); slot = TOI
            rank within team F/D (F1 = ranks 1-3, D1 = 1-2); PP1 = top-5 PP
            TOI (skater logs). Pregame inputs = the player's previous game;
            linemate rate = linemates' points per game over 82 games
            (official outcomes, shrunk 30). The TOI-rank slot is crude: it
            matches the NHL.com projected line 51% (top line 76%; 2,986
            player-games). 9,987 2025 BetOnline lines (122 slates), 4,412
            2026 live lines (41 slates).
            - 2025 beyond the model (z): PP1 +0.205 (4.7), linemate rate
              +0.070 per sd (3.4), line number +0.027 (1.0); beyond the
              market PP1 +0.119 (2.7), linemate rate +0.043 (2.1). PP1 last
              game: hit 54.2, model 48.2, market 51.8.
            - Gap closed vs market (correction fit on the earlier data, scored
              held out): 2025 second half: level 16%, + PP1 37%, + linemate
              rate 27%, + line, PP1, linemates 47% (vs level -1.90 [-3.37,
              -0.30] x1000); line slot alone adds nothing. 2026 live (fit on
              2025): level 32%, all three 41% (-1.56 [-3.19, 0.05]).
              Same-game values (not knowable pregame; upper bound): 92% on
              2025, 42% on 2026.
            - Correction: the 13-slate linemate test was underpowered; on the
              full season linemate rate adds information beyond the model and
              the market. PP role and linemates close about 9-31 points of
              the gap beyond the level; tonight's actual deployment would
              close most of it on 2025.
          - Actual deployment 2023-2026, no proxies (operator 2026-11-22: "a
            missing piece of data is not a reason to proxy if that data is
            available"; "whatever information we capture daily ... should
            match our data history back to 2023").
            `tmp/points_lines_hist/build_actual_lines.py`: saved official
            shift charts (events cache of `research_nhl_points_onice_xg.py`:
            2023 1,312 games, 2024 1,255 (57 empty at the NHL source), 2025
            1,311) + nhl.shiftcharts_shifts 2026 (372). Strength from the
            shifts (skaters per team per second, both goalies in): 5v5 trios
            and pairs grouped by shared 5v5 time, ranked by 5v5 TOI; PP
            seconds and PP1 (top 5) when the team has more skaters. Team PP
            about 277 s per game. Actual 5v5 unit vs the NHL.com projected
            unit: same 53%, top line 77% (2,986 player-games, 11-06..11-21).
            `test_actual_lines.py` (10,198 2025 lines, 4,412 2026): beyond the
            model PP1 +0.208 (z 5.1), linemate rate +0.086 (4.0), line number
            +0.038 (1.6); beyond the market PP1 (3.1), linemates (3.0).
            Gap closed, previous game: 2025 second half level 18%, + line,
            PP1, linemates 53% (-2.07 [-3.91, -0.18]); 2026 level 32%, 40%.
            Same game (not knowable pregame): 2025 89-112%, 2026 44-63%
            (PP share). Same reading as the TOI-rank version: the PP unit and
            linemates carry the information; line number adds nothing; the
            night's actual PP deployment is worth most of the gap.
            Not recoverable for history: pregame lineup news before our
            captures (NHL.com overwrites one article; captures from 11-06).
            Not published by our source: PP units (the NHL.com article lists
            lines, pairs, goalies, scratches and injuries only).
          - Gap closed so far (Points 0.5 vs market): PP role + linemates 9-31
            points beyond the level (above); role stand-in about 29% on 2025
            (7.55 -> 5.36, a full refit; overlaps the PP role); a priced-line
            level correction 16-58% depending on the sample, but fitted on
            priced lines it is a calibration layer (needs operator approval);
            line slot, top player out and recent-season refits none.
          - Open: the role input shadowing from 11-22; linemate rate as a
            model input (shift charts exist for 2025-26 only, so a refit would
            train on 2025; 2023-24 shifts are not loaded); tonight's PP unit
            and lines pregame (the captures carry no PP units); the
            team-goals arm (decision about 12-14).
        - Found while verifying, not fixed (same 9 failures before and after
          this change): `backend/tests/test_nhl_cross_market_daily_readiness.py`
          (2), `test_nhl_points_hgb_per_game_source.py` (2),
          `test_nhl_prediction_only_entry_points_v1.py` (5: four
          `SAVES_REFIT_HISTORY_DSN_MISSING`, one lane list now includes SOG).
  - Fixed 2026-11-01: the 8rain selector labelled every Saves row
    `NHL_SAVES_PHOENIX_PHOENIX_V2_REFERENCE` (a default, not the run's model;
    lineage only, the upload CSV has no model column).
    `select_nhl_points_saves_8rain_candidates.bind_saves_model_label` now reads
    the family and version from the daily run's Saves evidence for the same
    prediction artifact and fails closed if they are missing. Saves
    `prediction_identity` hashes in lineage files change once with the label.
  - Line ladder 18.5-30.5 was set from observation without research
    (operator); unchanged, untested.

### P2.40 Same-name players share a book's prices

- Status: **RESOLVED 2026-10-29** (found by the P2.38 input watch on the
  10-29 morning run). Contract: Comprehensive Daily Capture Contract,
  "Player name binding in market attachments".
- Defect: the SOG and Points attachments matched book names by full name and
  by first initial + last name across the slate. Books post one "Elias
  Pettersson" line (one quote per book, line and side); the forward 8480012
  and the defenseman 8483678 both got it on every VAN slate (SOG 12 slates
  from 10-04, Points 11 from 10-08). Andre Lee 8481732 got Anders Lee's prices
  through "a lee" (SOG 7 slates, Points 6); the same key collision touched
  Matthew/Miles Wood (6 slates) and Albert/Anton Johansson (Points, 3). The
  evaluation quote loader kept the last same-name row, so the forward's
  quotes went to the defenseman in the two-sided and gap-band tables.
- Fix: `backend/nhl/market_name_identity.py`. A shared key prices nobody;
  a reviewed binding (`backend/nhl/config/market_name_bindings.json`, Elias
  Pettersson -> 8480012 with evidence) gives the full name to one player.
  Rerun of the 10-29 inputs: only the defenseman Pettersson (4 SOG and 1
  Points line) and Andre Lee (3 SOG lines) lose prices; every other row is
  identical. Weekly two-sided cache moved to v3: on each VAN slate about two
  two-sided lines per lane (SOG 1.5/2.5, Points 0.5/1.5) move from the
  defenseman to the forward (checked 10-11, 10-13, 10-20, 10-22, 10-27).
- Not changed: earlier daily attachment artifacts are immutable and keep the
  wrong prices on those rows; past daily performance summaries and the
  published week-ending 10-24 report are not regenerated. The 10-31 weekly
  build is the first to use the rule.

### P2.39 HGB Points star ceiling: GLM-offset candidate

- Status: **IN PRODUCTION 2026-11-01: goals + assists model (identity `8cda6061…`), PP-corrected refit as rollback** (OFFSET+DEFENSE frozen and rolled back the same day) (decided 2026-10-30) (research 2026-10-28, operator request). Production HGB Points
  under-predicts top scorers: trees cannot go past the training range
  (`player_points_last10` p99 1.6); McDavid 10-28 (34 points in 12 games)
  gets 1.14 expected points, Under 1.5 at -216 against a book +122.
- Script `backend/nhl/scripts/research_nhl_points_hgb_star_ceiling.py`
  (local inputs only: P2.31 2023-24 training and 2025 holdout matrices, Points
  HGB captures, a `--price-both-sides` export). Output
  `artifacts/analysis/nhl/points_hgb_pp_corrected_refit/star_ceiling_2026-10-28/`.
  Candidates on the same rows, features and preprocessing as production:
  GLM (Poisson regression) and OFFSET (production HGB recipe fitted as a
  multiplier on the GLM: target y/m, weight m).
- 2025 holdout (47,023 player-games; log-loss difference vs production,
  95% interval over 166 dates): OFFSET better at every line (0.5 -0.0012,
  1.5 -0.0016, 2.5 -0.0006; all exclude zero); GLM worse at every line
  (+0.002 to +0.005). Season 1.2+ points/game (1,003): OFFSET -0.008 to
  -0.010 (intervals reach zero); mean expected 1.09 vs production 1.01,
  actual 1.22.
- 2026 two-sided lines 10-16..10-27 (2,915 rows, 11 dates): OFFSET vs
  production -0.0013 overall (not significant); 1.2+ points/game (299):
  -0.017 (interval reaches zero); the gap to the market there falls from
  +0.024 to +0.006. The "model favorite, market underdog" cohort is not
  fixed (production 67-77, OFFSET 69-86). McDavid 10-28: 1.14 -> 1.41
  (market about 1.7).
- Superseded 2026-10-30: the earlier next step was a route A shadow of at
  least 4 weekly evaluations. GLM rejected.
- **Operator decision 2026-10-30: correct, do not shadow.** The ceiling is a
  defect shown over a whole season (2025 holdout: production 1.01 expected vs
  1.22 actual for 1.2+ points/game), so it is corrected rather than observed,
  as with the SOG HGB promotion of 2026-10-25 (model promotion rules,
  "Operator decisions outside these routes"). OFFSET is the correction for
  the ceiling only; it is not expected to fix the other findings below.
  Timing: addressed at the month-end review together with the other
  findings, run after the 2026-10-31 slate (a large one) is graded by the
  2026-11-01 morning reconciliation, so October is complete. Before it goes live: reproducible refit,
  frozen artifact with its own identity, one-step rollback, live parity on a
  current slate (side flips reviewed, especially defensemen and stars);
  current HGB stays as a shadow.
- **Month-end review list (findings to address together, 2026-10-31):**
  1. Points star ceiling: OFFSET (this item).
  2. Points underrates players who score without shooting (playmakers):
     no assist or playmaking input. Top third of forwards by points per
     SOG: actual 0.75, model 0.66, market 0.71 (P2.29 cause study). Example
     2026-10-30: Matthew Tkachuk (4G 16A, about 0.74 points per SOG), model
     1.09 expected points vs market about 1.2-1.3.
  3. Position is not a Points input; defensemen are overrated (P2.29).
  4. Missed games deflate `last10_team_sog_share` (P2.29, P2.38).
  5. Plus-money-against-model picks (P2.29): recheck per line (1.5 / 2.5 /
     3.5) and per market, not pooled; SOG Under 3.5 on star shooters
     (market P(over) 35%+) has beaten the market, 57-28 vs 48.9 expected
     wins through 10-27, so it may not belong in an exclusion.
  6. SOG Under 2.5: weakest two-sided segment on 10-29 (25-28), and the
     operator's 10-29 paper Under 2.5 bets on top-six forwards went 5-6;
     check whether it is the SOG form of the star ceiling.
- **Planned approach for items 1-4 (operator-agreed 2026-10-30):** one
  Points refit carrying OFFSET plus three input changes, so there is one new
  model identity and one rollback:
  - Item 2: assist inputs, assists per game over the last 10 and the season,
    plus involvement (share of team goals the player had a point on).
    Goals and assists come separately from the restored 2023-25 official
    outcomes and the 2026 reconciliation packages (the database log
    goals/assists columns are empty for every season). Primary vs
    secondary and PP assists are not available. Held back: separate goals
    and assists models.
  - Item 3: `is_defense` from `nhl.players` (F/D/G only), as the SOG HGB
    already uses.
  - Item 4: correct `last10_team_sog_share` to use only games the player
    played, in training and live alike.
  - Each change is added on its own, scored on the 2025 holdout and the 2026
    retrospective lines; any that does not help is dropped before the
    freeze. Then live parity (side flips reviewed for defensemen, stars and
    playmakers) and the current HGB kept as a shadow.
- **Month-end review results (2026-11-01, research only).** Script
  `backend/nhl/scripts/research_nhl_points_hgb_month_end_refit.py` (reuses the
  P2.31 refit pull and labels, live `build_features`, the 10-28 OFFSET recipe;
  research login, read-only snapshot 2026-11-01 15:13 UTC). Output
  `artifacts/analysis/nhl/points_hgb_pp_corrected_refit/month_end_2026-11-01/`;
  2026 rows from export `full_window_2026-11-01_both_sides`. Training 90,486
  (2023-24), holdout 47,023 (2025), 2026 two-sided lines 4,057 (latest pregame
  per player-game and line, 15 dates 10-16..10-31). Log-loss differences below
  are x1000, 95% interval over slate dates; negative is better.
  - Holdout `mean_pp_toi_last10` differs from the 10-24 matrix on 13,141 rows
    (2025 PP fills since); production scores slightly better on the new values
    (0.5994 vs 0.6007 at 0.5), so the drift does not favour the candidates.
  - OFFSET vs production: holdout 0.5 -0.6 (-1.1..-0.0), 1.5 -1.0 (-1.6..-0.5),
    2.5 -0.3 (n.s.); 2026 -0.2 (-3.4..+2.8). The star lift is partial: holdout
    1.2+ points/game expected 1.04 -> 1.10 (actual 1.22); 2026 1.10 -> 1.11.
  - DEFENSE (item 3), vs OFFSET: holdout 0.5 -3.3 (-4.0..-2.6), 1.5 -2.0,
    2.5 -0.9, all excluding zero; defensemen expected 0.38 -> 0.34 (actual
    0.35). 2026 -2.2 (-6.7..+1.4); playmakers vs production -8.4 (-14.8..-2.6).
    **Kept.**
  - ASSISTS (item 2), vs OFFSET: holdout -0.2/-0.2/-0.0 (all reach zero);
    2026 +1.9 (+0.6..+3.2), worse. **Dropped.** Playmakers' gain comes from
    DEFENSE (forwards no longer share the defense level), not assist inputs.
  - SHARE (item 4), vs OFFSET: holdout -0.1/-0.0/+0.1 (n.s.), stars worse
    (1.5 +4.8, +1.4..+8.0); 2026 +1.5 (-0.1..+3.2). **Dropped.** The missed-games
    deflation is real for single players but does not improve scores.
  - All four together vs OFFSET: holdout -3.6 at 0.5 (about DEFENSE alone);
    2026 +0.3, and defensemen +7.6 (+1.0..+15.9). Not used.
  - Candidate **OFFSET+DEFENSE** vs production on 2026 by line: 0.5 -3.9
    (-8.6..+0.1, 2,012), 1.5 -1.2 (-5.3..+3.6, 1,561), 2.5 -0.1 (484). Side
    flips 112 of 2,012 at 0.5, 5 of 1,561 at 1.5, 0 at 2.5. Every model is
    still behind the market on two-sided lines (production +10.1, +13.4,
    +26.0 by line; OFFSET+DEFENSE +6.2, +12.2, +25.9).
  - Item 5 (plus-money-against-model, per line; weekly cache, two-sided
    10-10..10-31): Points Under 0.5 is the losing cohort, 139-205 (40%) with
    model 60% vs market 44%, log loss 0.772 vs 0.667; Points Over 0.5 46-43.
    SOG HGB (from 10-25) is small per line: Over 1.5 12-22, Under 1.5 36-28,
    2.5 26-20. SOG Under 3.5 with market P(over) 35%+: HGB 38-18 (68%, market
    57%), formula 41-21; not an exclusion.
  - Item 6 (SOG Under 2.5): HGB 248-139 (64.1%) vs market 66.0%, model 69.4%,
    one week. The model is about 5 points overconfident at every shooter
    level (market P(over 2.5) below 30%: 74% vs model 79%; 40-50%: 47-47 vs
    model 59%), so it is calibration, not a star ceiling. The formula went
    420-174 (70.7%) on the same line 10-10..10-24. WATCH: recheck after the
    11-07 weekly; a SOG calibration fix would be its own item.
  - Superseded 2026-11-01: next step was freeze and parity (done below).
- **Frozen and live 2026-11-01 (operator approval "Yes, freeze it").**
  `freeze_nhl_points_hgb_offset_defense.py` wrote
  `points_hgb_pp_corrected_refit/production_2026-11-01/`: training frame
  (90,486 rows, SHA in contract), artifact SHA-256 `2e33fedc…`, model identity
  `37771281…`; two refits and the frozen artifact identical on the 47,023-row
  holdout (reproducibility PASS). Live wiring: `prepare_authoritative_inputs`
  reads `nhl.players.position` in its read-only snapshot and writes
  `is_defense` on the canonical slate; the exporter passes it through; the
  scorer takes each artifact's `feature_columns` and applies
  `GLM_TIMES_HGB_OFFSET`; `FEATURE_CONTRACT` comes from the contract
  (`NHL_POINTS_LEADER_CORE_FEATURES_V2_DEFENSE`). Rollback: `CONTRACT_PATH =
  PP_CORRECTED_CONTRACT_PATH`. Routine-integration evidence refreshed (gate J
  PASS). Contract: capture contract "HGB Points fitted artifact"; promotion
  rules "Operator decisions outside these routes".
  - Live parity 2026-11-01 (production prepare and capture path, research
    login, output under `tmp/p2_39_parity/`): 257 player-games, positions all
    resolved (81 defensemen), deterministic replay PASS, 0 invalid, 0 ladder
    crossings; this morning's production capture equals the old model on the
    same features (max difference 2e-16). Flips 11/257 at 0.5 (6 defensemen
    to Under, 5 forwards to Over), 1 at 1.5, 0 at 2.5. Mean expected:
    forwards 0.424 -> 0.445, defensemen 0.355 -> 0.321. McDavid (8478402,
    2.64 points/game) 1.07 -> 1.84.
  - Known limitation: `is_defense` is a level shift, so the few high-scoring
    defensemen are pulled down too far. 2025 holdout, defensemen with 10+
    games: 0.8-1.0 points/game actual 0.88, old 0.77, new 0.74; 1.0-1.2
    (199 rows) actual 1.01, old 0.96, new 0.88, 0.5 log loss 0.665 vs 0.653.
    Live example 8480800 (1.33 points/game) 0.97 -> 0.64, Over 0.5 -> Under.
    Possible fix at a later refit: a defense-by-scoring interaction (the
    holdout has few such rows). WATCH in the weekly report.
  - Shadow: the previous artifact is not yet a graded daily shadow lane. Its
    predictions are a pure function of each capture's retained
    `features.csv` (core ten columns) and the frozen artifact, so a paired
    comparison can be rescored at any time; adding it to the weekly report is
    open work.
  - Noticed, not changed: `cli.py` labels the Points fitted model's
    `canonical_artifact_path` with the V1 joblib path (stale since 10-24; the
    SHA beside it comes from the capture and is correct).
- **Rolled back 2026-11-01 (operator decision).** Production is again the
  PP-corrected refit `fb701c67…` (`CONTRACT_PATH = PP_CORRECTED_CONTRACT_PATH`;
  integration evidence refreshed, gate J PASS). OFFSET+DEFENSE was selected
  from about 07:40 to 10:50 PT; no scoring run used it (the 10:30 ET run was
  `--morning-only`, Points lanes PREREQUISITES_READY only). Operator reasons:
  a known limitation on a player segment should not be put to use, and one
  global defense coefficient is a careless fix for players who perform at
  different levels. The approach was not supported where it mattered: on
  2026 two-sided lines DEFENSE alone was not significant (-2.2, interval
  reaches zero) and defensemen were worse (+2.0, n.s.); on the 2025 holdout
  the gain came from overrated low-scoring defensemen while 1.0-1.2
  points/game defensemen got worse. The month-end evaluation checked lines
  and sides but not player tiers (promotion rules A4 now say to).
  - Data behind the defensemen counts (corrects the earlier "training-type"
    wording): training is 2023-24 (2023-10-10..2025-04-17, 30,215 defenseman
    rows; 1,249 rows with 10+ games and 0.8+ points/game, 37 players); the
    736/771 figure is the 2025 holdout (2025-10-07..2026-04-15, 15,793
    defenseman rows; 771 such rows, 29 players). October 2026 (10-16..10-31)
    was only the second test set, never training.
  - Retained plumbing (inert under the ten-feature contract): per-artifact
    `feature_columns`, `GLM_TIMES_HGB_OFFSET` scoring, the position guard,
    and `is_defense` on the canonical slate from `nhl.players`.
  - Next (research, before any refit goes live): a player's own scoring rate
    instead of group rules. Candidate: a shrunk points per game from prior
    and current seasons weighted by games (as the SOG SHRUNK_180 rate), so a
    1.3 points/game defenseman or a star is scored on his own record; then
    position interacting with usage (TOI means less for a defenseman's
    points). A hard star tier only as a bet guard where the model
    extrapolates, not as a model input. Gate: no player tier (stars,
    high-scoring defensemen, playmakers, low-usage defensemen; n >= 200)
    worse than production on the 2025 holdout or 2026 lines. Data gap: 2023
    training rows have no 2022 season in the restored outcomes.
  - Operator 2026-11-01: own-rate prior is the testing path; no bet guard;
    obtain 2022 if available.
- **Own-rate research (2026-11-01, research only, production unchanged).**
  - 2022-23 totals: not in the database or retained files (database
    goals/assists are empty for every season). Fetched from the NHL stats
    API season summary with `backend/nhl/scripts/fetch_nhl_skater_season_totals.py`
    (raw pages and SHA-256 under
    `artifacts/analysis/nhl/points_official_outcome_restoration/2026-11-01_skater_season_totals/`;
    951 skaters 2022-23). Validation on 2023-24 against our restored
    outcomes: all 918 players present, games equal for 918, points equal for
    844 (the other 74 differ by 105 of 21,679 points, both directions,
    consistent with later NHL scoring corrections our first-count labels do
    not take).
  - Script `backend/nhl/scripts/research_nhl_points_hgb_own_rate.py`, output
    `points_hgb_pp_corrected_refit/own_rate_2026-11-01/`. Input
    `own_rate_k = (prior-season points + season points so far + k * mu) /
    (prior-season games + season games so far + k)` plus `own_games`; `mu` =
    previous season's league points per game (all skaters; POSPRIOR variant
    by position group). Rows with a prior season: train 85,764 of 90,486,
    holdout 42,241 of 47,023. Candidates on the production recipe (HGB) and
    OFFSET, k 10/30/60, POSPRIOR, and 2024-only training.
  - Best: **HGB+OWN_k30** (no position input) and HGB+OWN_POSPRIOR_k30. 2025
    holdout vs production x1000, all rows: k30 -4.4/-4.6/-2.0 at
    0.5/1.5/2.5, POSPRIOR -5.4/-5.1/-2.2, all intervals excluding zero (the
    withdrawn OFFSET+DEFENSE was -3.9/-3.0/-1.2). Tiers (k30, at 0.5/1.5):
    star forwards -14.6/-22.8; star forwards early season (prior 1.0+
    points/game) -43.6/-96.3; playmakers -7.2/-8.6; high-scoring defensemen
    -7.6/-3.7; top defensemen (1.0+) -7.9/-12.0; low-usage defensemen
    -5.0/-2.5; early season -8.3/-10.3. Only cell worse: low-usage forwards
    0.5 +0.14 (-1.5..+1.9) for k30, 2.5 +0.06 (-0.5..+0.6) for POSPRIOR;
    every other tier-line of n >= 200 is better. Strict gate (no point
    estimate worse) fails on those noise-level cells.
  - Levels, 2025 holdout (actual / production / k30): star forwards 1.08 /
    0.95 / 1.01; star forwards early 1.03 / 0.73 / 0.92; top defensemen 0.98
    / 0.94 / 0.95; low-usage defensemen 0.21 / 0.26 / 0.24.
  - 2026 two-sided lines (4,057): k30 -6.0 (-11.9..+0.2), POSPRIOR -6.3
    (-13.3..+1.3); the market is still -13.3 vs production. Tiers under 200
    rows (report only): high-scoring defensemen +25.5 (128 rows), top
    defensemen +42.3 (72 rows, 22 games, 9 players). Those nine averaged
    1.36 points against production 0.94; both models were under, the
    candidate slightly more (Over 0.5 58% vs 60%, actual 72%), mostly Seth
    Jones (prior 0.62 points/game, 2.0 actual over 3 games).
  - POSPRIOR is not a fading position effect: with k 30 the position rate
    keeps 25% weight at 90 games. k30 uses no position at all.
  - OFFSET with own rate lifts the extreme stars more (McDavid 10-28: k30
    1.28, OFFSET+OWN_k30 1.57, production 1.14) but fails more tier-lines
    (4); 2024-only training is worse everywhere (2022 prior helps).
  - Open for the operator: whether noise-level tier cells (interval
    centred on zero) block, and which candidate to freeze. Not frozen.
- **Missing-contributor diagnostics (2026-11-01, operator question: is a big
  points driver overlooked?).** Residuals of HGB+OWN_k30 on the 2025 holdout
  (actual / expected by quintile, strict-prior inputs; scratch scripts
  `tmp/p2_39_env.py`, `tmp/p2_39_mates.py`, `tmp/p2_39_shift_mates.py`):
  - The model has no input for the game the player is in. Opponent goals
    against per game (last 20, from restored official goals): actual/expected
    0.99, 1.00, 1.03, 1.09, 1.07 by quintile while the model's mean is flat
    (0.443-0.452). Team goals for: 1.01-1.06. Combined team GF x opponent GA:
    0.99 -> 1.04-1.09. Adding the two rolling rates as inputs did not help
    (+0.2 x1000, n.s.): noisy proxies.
  - Linemates: computed skater-only top linemate per game from
    `nhl.shiftcharts_shifts` (2025 and 2026 only; 2023-24 shifts are not
    stored). Mid-scoring players: 0.94 with the weakest quarter of
    linemates, 1.11 with the strongest. As an input (trained 2025 first
    half, tested second half) not significant.
  - Season level: the candidate under-predicts all of 2025 by 3.5% (0.444 vs
    0.460); 2025 scoring rose over 2024 and the model cannot see the current
    league scoring level.
  - Conclusion: no single hidden variable; several moderate ones that all
    describe the game environment (how many goals the team will score
    tonight: opponent, goalie, pace, league level) and deployment (line, PP
    unit). The market sees these through game totals and lineup news; the
    model sees none directly. Points = the player's share of team goals x
    team goals; the model has only the share side.
  - Data defect: `nhl.shiftcharts_pairings_game.top_mate_player_id` is
    usually the player's own goalie (goalies are not excluded; e.g. 8480280,
    3,534 s); the derived overlap tables inherit it. Not used by production.
  - Odds capture has no game totals (markets: h2h and player props only).
  - Candidate next tests: (a) an expected-team-goals input from a team
    scoring model (team and opponent rates, starting goalie, home, rest,
    league level), with points as share x team goals; trainable on 2023-25
    now. (b) Linemates and PP unit: needs 2023-24 shift charts (NHL API,
    free) to train. (c) Market game totals: add `totals` to odds capture
    (about +10% credits) and obtain history for training.
- **Operator 2026-11-01: team goals agreed; obtain shift charts; add totals.**
  - Totals: `totals` added to `backend/nhl/odds_markets.py` (commit
    6d063e22), shared by the daily and CLOSING captures; 24 credits per paid
    event (was 21), 384 at the 16-game cap. Retained only; no lane reads it.
    Testing market totals as a Points input needs some weeks of captures.
  - Shift charts: already retained by the 2026-10-16 PP-TOI recovery under
    `artifacts/analysis/nhl/pp_toi_historical_recovery_2026-10-16/official_sources/game=<id>/`
    (shiftcharts, pbp, boxscore) for every 2023 and 2024 game with skater
    logs (1,312 and 1,230); 2025-26 are in `nhl.shiftcharts_shifts`. 53 late
    2024-25 games (2024021235 onward) have empty payloads; a refetch on
    2026-11-01 (`official_sources_refetch_2026-11-01/`) is still empty, so the
    NHL does not publish them. No download was needed.
  - Goals vs assists (operator question; `tmp/p2_39_granularity.py`, 2025
    holdout, 10+ games): at equal expected points, goal-heavy, balanced and
    assist-heavy players reach 2+ and 3+ points at the Poisson rate within
    about one point (P(2+) observed vs Poisson in the 0.65-0.9 band: 19.8 vs
    17.8, 18.3 vs 17.9, 19.1 vs 17.5), variance/mean about 1.0 in every band;
    P(2+ | 1+) is lower for assist-heavy players (24% vs 27%). The goal and
    assist mix does not change the count shape, so separate goal and assist
    models are not indicated; the small under-prediction at 2+ is shared by
    all mixes (level and game environment).
  - Team goals (`backend/nhl/scripts/research_nhl_team_goals_model.py`,
    output `points_hgb_pp_corrected_refit/team_goals_2026-11-01/`; team
    2022-23 totals from the NHL stats API team summary via
    `fetch_nhl_skater_season_totals.py --teams`). Team and opponent goals
    and shots for/against, shrunk to the previous season (k 20 games), last
    10, rest, home, league level to date. 2025 team-games (2,612): Poisson
    GLM log loss 1.9245 vs league-and-home baseline 1.9335, correlation with
    goals 0.16; top and bottom predicted fifths scored 3.54 and 2.75. 2026
    (452): 1.9470 vs 1.9604, correlation 0.23. HGB was worse than the
    baseline. Pregame team scoring is only weakly predictable from team
    history.
  - Expected team goals as a Points input on top of HGB+OWN_k30: 2025
    holdout +0.12/+0.04/-0.05 x1000 at 0.5/1.5/2.5 (no gain; star forwards
    0.5 +3.95, top defensemen +9.7), with the player's share of team goals
    no better; 2026 lines -2.4 vs production against -6.0 for k30 alone.
    **Dropped.** The player's own rate already carries most of what team
    history says about his scoring; the market's remaining edge is more
    likely same-day information (lines, PP units, goalie starts, injuries)
    and its own totals.
  - Next: linemates and PP unit from the retained 2023-25 shift charts
    (skater-only, goalies excluded; the stored pairing table is unusable),
    and market totals once enough captures exist. HGB+OWN_k30 remains the
    best candidate; not frozen.
  - Operator 2026-11-01: goals and assists are their own bet markets, so
    goal and assist models feeding Points are worth testing even though the
    count shape does not depend on the mix (the gain would be a better
    expected total: goals follow shots and finishing, assists follow
    linemates and the power play). Untested so far; the month-end ASSISTS
    test only added assist inputs to the Points model.
  - Stronger team-scoring signals than season history, to test: market
    totals and implied team totals (captured from 2026-11-01), the starting
    goalies (needs P2.41), shot quality (expected goals from the retained
    play-by-play shot locations instead of raw goals and shots), and lineup
    news. Pregame team scoring is noisy for everyone; the predictable part is
    about +/-0.5 goals around 3.
- **Linemates and power-play unit (2026-11-01, operator: "start on
  linemates first"; low-usage forwards excluded from the gate and revisited
  later).** `backend/nhl/scripts/research_nhl_points_hgb_linemates.py`,
  output `points_hgb_pp_corrected_refit/linemates_2026-11-01/`.
  - MATES: the two most-overlapping skater linemates in the player's
    previous game this season (second-by-second shared ice time, goalies
    excluded; 2023-24 from the retained shift charts, 2025-26 from
    `nhl.shiftcharts_shifts`; 134,450 player-games, 3,751 games), scored by
    their own rate tonight, plus the share of ice time with the top linemate.
    PP: share of the team's power-play time, last 10 games. Coverage: train
    95-98%, 2025 holdout 75% (shifts stored for 1,036 of 1,312 games), 2026
    95-100%.
  - On top of HGB+OWN_k30, 2025 holdout x1000 at 0.5/1.5/2.5: MATES -0.09 /
    -0.20 / -0.25, PP -0.07 / +0.14 / +0.08, both +0.21 / +0.27 / +0.17;
    tiers mixed (MATES early-season stars 1.5 +6.1, high-scoring defensemen
    early +5.7/+7.8). 2026 lines vs production: k30 -6.0, MATES -4.5, PP -5.4.
    **Neither adds anything beyond the own rate**, which already carries the
    player's deployment history.
  - With low-usage forwards excluded, **HGB+OWN_k30 passes the tier gate**
    (0 of 30 tier-lines worse than production on the 2025 holdout).
- Pregame starting goalie (operator asked what the options are; recorded for
  later): (1) NHL.com daily projected-lineup articles, already accepted by
  `saves_shadow.core.qualify_starter_evidence` (24-hour freshness) but not
  collected; (2) the goalie a book lists for `player_total_saves`, already in
  every odds capture (a concordance study against actual starters is
  possible on 2026 captures); (3) third-party starting-goalie sites (terms of
  use); (4) the NHL gamecenter near puck drop (confirmed starters only, late).
- **In-game patterns and opponent goaltending (2026-11-01, operator: exhaust
  the search before freezing).** `backend/nhl/scripts/research_nhl_points_game_context.py`
  (retained play-by-play 2023-25, 3,839 games, 23,504 goals; output
  `points_hgb_pp_corrected_refit/game_context_2026-11-01/`) and scratch
  `tmp/p2_39_opp_multiplier.py`.
  - Timing: goals per game-minute 0.088 (1st), 0.103 (2nd), 0.091 / 0.089
    (3rd to 55:00), 0.159 in the last five minutes, where 47% are empty-net;
    power play 22% of goals, even across periods; overtime 2.5%; 2.69 points
    per goal.
  - Clusters: a next goal within 120 s happens less than chance (15.5% vs
    17.9% with each game's goal count drawn from the league's own timing;
    95% chance band 17.5-18.4%), within 60 s 7.1% vs 9.7%: the faceoff reset
    spaces goals out. Quick follow-ups split 53% same team / 47% other
    (about even, no momentum); 8% are empty-net and 16% power play. Non-empty-
    net goals go to the trailing team 52-54% (mild score effect). Perceived
    clusters are chance bunching plus late empty-netters.
  - Opponent: HGB+OWN_k30 misses follow the opponent, 2025 holdout
    actual/expected 1.10 vs the weakest-defence fifth, 0.97-1.06 by goalie
    save rate; weak defence plus weak goalie 1.084, strong 0.948. As tree
    inputs (actual starter's shrunk save rate, opponent goals and shots
    against) worse: +0.8 to +2.95 x1000. As a fitted pass-through multiplier
    (opponent goals against over league level, exponent 0.82 on 2023-24):
    -0.34 / -0.12 / -0.08 at 0.5/1.5/2.5, intervals include zero, stars
    slightly worse; goalie multiplier -0.11 / +0.11. A ~10% mean shift at the
    extremes is small next to per-game noise. Not kept; a goalie input would
    also need a pregame starter source.
  - League level pass-through (league goals per team-game so far over last
    season's): +0.18 / +0.25 / +0.14, worse. 2025 rose 1.9% over 2024 while
    the model runs 3.5% low, so the level does not explain that gap.
  - Conclusion: with the data held (outcomes 2022-26, shifts, play-by-play,
    goalie logs, team rates), the own rate is the one input that clearly
    improves Points; game environment, linemates, PP share and opponent each
    add at most noise-level amounts. Untested: market totals (captured from
    2026-11-01) and goal/assist component models.
- **Late-game situation and market-implied team scoring (2026-11-01,
  operator: "season rates are not situational"; held data only, no provider
  spend).** `backend/nhl/scripts/research_nhl_points_late_game_market.py`
  (output `points_hgb_pp_corrected_refit/late_game_market_2026-11-01/`) and
  scratch `tmp/p2_39_winprob.py`.
  - Held market history: 2025 full-season moneyline and puck line (T-15
    recovery, 2026-09-15), 2025 daily prop captures for 907 games (points,
    SOG, saves; no totals or moneyline) in `backend/nhl/exports/odds_history`,
    2026 moneyline and props daily (totals from 2026-11-01).
  - Late game: empty-net points are 6% and last-five-minutes points 12% of
    all points. 2025 holdout misses by the player's empty-net involvement and
    the market's pregame win probability: high-involvement players 0.985 on
    heavy underdogs vs 1.105 on heavy favourites, but the middle groups are
    not ordered (1.074, 1.008, 1.004). Inputs on top of HGB+OWN_k30: empty-net
    and late rates (shrunk, prior season plus this season) +0.4 at 0.5 and
    fail the tier gate; a team-history strength gap passes but is +0.3 at
    0.5; the market win probability as a fitted multiplier (0.080 per
    log-odds, fitted Oct-Dec, tested Jan-Apr 2025, 24,306 rows) -0.13 /
    -0.08 / -0.12 x1000, intervals reaching zero; with an empty-net
    interaction +0.22 / +0.14 / -0.07. Not kept.
  - Market-implied team scoring: each player's teammates' market expected
    points (from 0.5 no-vig prices, own price left out) over the model's for
    the same teammates; 13,301 priced player-games, factor for 818 games
    (median 1.09: the market prices listed players about 9% above the model,
    the known level gap). As mu x factor^0.627 (fitted Oct-Dec), Jan-Apr
    -0.55 / -0.72 / -0.46 x1000, intervals reaching zero; for unlisted
    players +0.28 / -0.39 / -0.28. Marginal.
  - Paid historical totals: not requested; the held data already gives a
    market team-scoring measure, and it adds little.
  - Conclusion: the search with held data is exhausted; HGB+OWN_k30 is the
    candidate. Still open: goal/assist component models; market totals as
    captures accumulate.
- **Goal and assist component models (2026-11-01, operator: no freeze until a
  meaningful or failing contributor).** `backend/nhl/scripts/research_nhl_points_goal_assist.py`,
  output `points_hgb_pp_corrected_refit/goal_assist_2026-11-01/`. A goals HGB
  and an assists HGB (production recipe, official goals and assists from the
  restored 2023-25 outcomes; labels sum to points exactly) on the ten core
  inputs, the own points rate, and the player's own goal and assist rates
  (previous season plus this season, shrunk by 30 games; 2022-23 from the
  stats API); expected points = goals + assists. Control: one points model
  with the same added inputs.
  - **Meaningful.** vs HGB+OWN_k30 on the 2025 holdout: -0.84 (-1.32..-0.35),
    -0.80 (-1.24..-0.37), -0.39 (-0.71..-0.08) x1000 at 0.5/1.5/2.5, all
    excluding zero. vs production -5.24 / -5.36 / -2.37 (best candidate);
    passes the tier gate (low-usage forwards excluded). The control gains
    less (-0.53 / -0.32 / -0.20) and fails the gate, so the split itself
    carries the gain. Components beat points split by league share on their
    own targets: goals log loss 0.4525 vs 0.4582, assists 0.6428 vs 0.6454.
  - Tiers vs k30: early-season stars 1.5 -7.50 (-13.0..-1.0), 2.5 -7.86;
    defence 1.5 -0.74; watch: early-season high-scoring defencemen +11.3 /
    +9.8 at 0.5/1.5 (260 rows, intervals reach zero; still better than
    production).
  - 2026 two-sided lines vs production: -6.84 (k30 -6.01); high-scoring
    defencemen +0.95 (k30 +25.5); early-season stars -55.1 (k30 -29.8).
  - Candidate for freeze: GOALS+ASSISTS (also gives anytime-goal and assist
    expectations directly). Not frozen.
- **Frozen and parity-checked 2026-11-01 (operator: "Yes, freeze it").** One definition for training and live:
  `backend/nhl/points_component_features.py` (counts from official outcomes
  only). `freeze_nhl_points_goals_assists.py` wrote
  `points_hgb_pp_corrected_refit/production_2026-11-01_goals_assists/`
  (training frame 90,486 rows, prior-season totals 2022-2025 and league rates
  with SHA-256, artifact `c9ac141d…`, identity `8cda6061…`); two refits and the
  artifact identical on 47,023 holdout rows (PASS). Holdout vs production
  -5.24 (-6.67..-3.88), -5.26 (-6.76..-3.89), -2.16 (-3.06..-1.31) x1000 at
  0.5/1.5/2.5. Scorer structure `GOALS_PLUS_ASSISTS`; exporter
  `add_component_features` under a contract that lists the inputs.
  - Live parity (`backend/nhl/scripts/parity_nhl_points_goals_assists.py`,
    production input step through the research login, frozen contract
    selected in-process only): replay 2026-10-31, 502 player-games, component
    inputs equal the freeze path (max difference 1e-16); 2026-11-01, 258
    player-games, 0 invalid, 0 missing inputs, ladders monotone, side flips
    vs production 14 / 0 / 0; mean expected 0.401 -> 0.413; 1.2+ points/game
    0.98 -> 1.07, 0.8-1.2 0.85 -> 0.81. Examples: McDavid 1.07 -> 1.66; Troy
    Terry (first game of the season) 0.22 -> 0.76 from last season; Neal
    Pionk (D) 0.71 -> 0.51.
  - Found while wiring: live Points history was 120 days only, so
    season-to-date counts would truncate from about late December while
    training counted full seasons. `prepare_authoritative_inputs` now reads
    from the earlier of 120 days back and September 1 (no change before late
    December). Contract: capture contract "Points history window".
  - Season rollover: the frozen prior-season table holds 2022-2025; scoring a
    2027 slate needs 2026 totals added (fails closed until then).
  - Tests `test_points_goals_assists.py`. Integration evidence refreshed.
  - **Cut over 2026-11-01 (operator: "Yes, cut over"; no shadow period).**
    `CONTRACT_PATH = GOALS_ASSISTS_CONTRACT_PATH`; rollback
    `PP_CORRECTED_CONTRACT_PATH`. Runtime files committed (model, contract,
    prior-season totals, league rates); training and holdout frames stay
    local. Integration evidence refreshed (gate J PASS). Rerun of live parity
    through the unpatched production path: 11-01 predictions identical to the
    pre-cutover parity (258 rows, difference 0). The parity script now
    compares against the PP-corrected refit by path.
  - Fixed in the cutover: a slate with no history rows crashed the component
    step (empty columns are not numeric); the exporter now casts the history
    counts first, so no history means zero counts. Found by
    `test_points_team_shots_evidence`.
  - October month-end, goals + assists vs published on the same graded rows
    (16,533 picks, every published player-game traced to its capture inputs;
    `month_end_model_evaluation_2026-10.md`): log loss 0.3129 vs 0.3239, W-L
    14212-2321 vs 14147-2386; two-sided 0.5127 vs 0.5322, 4393-1466 vs
    4355-1504. Bands: two-sided Under 0.5 below .30 -3.4 (was -7.3); 1.5 and
    2.5 Unders -2.6 (were -4.4 and -4.3). Still flagged: 0.5 Overs at
    .50-.60 win 6-7 points above confidence; 0.5 Overs above .70 -5.8 (79
    picks); 0.5 Unders at .45-.50 -5.1 (333). The model still trails the
    market where it is 10+ above it on Unders. Retrospective (October lines
    were also seen in the research).
  - Deferred: input watch training ranges for the four component inputs
    (it checks the ten core inputs only); 2026 totals into the prior-season
    table before the 2027 season; first natural run to confirm the receipt's
    `model_identity` is `8cda6061…`.
- 2026-11-03 high-volume defensemen check (from Chychrun 11-03: model 59.4% for
  1+ point, market about 50%, his record 54%). Read-only, on the frozen 2025
  holdout predictions of the production model (`8cda6061…`, fit on 2023-24),
  players with 5+ prior games, position from `nhl.players`. Defensemen by
  last-10 SOG per 60 quintile: model vs actual 1+ point within 1.4 points in
  every quintile; top quintile 2,822 rows, 39.3% vs 39.7%. Top-quintile D at
  model 55-60%: 173 rows, actual 63.0%. D at 7.5+ SOG per 60: 384 rows, 47.1%
  vs 49.2%. Chychrun himself: 75 rows, 51.6% vs 53.3%. No overrating; if
  anything slightly under. Forwards' top quintile 48.3% vs 51.6%. No change.
- 2026-11-05 two-sided Points 0.5 gap by model (operator: find what drives the
  two-sided gap; no calibration layer). Read-only; published production picks
  10-10..11-04 (6,370 settled at 0.5, 3,427 two-sided with a market no-vig
  price), features joined from each capture's `features.csv`; scratch under
  `tmp/pts_std*.pkl`. Off two-sided lines the published model was within
  about 2 points in every PP-TOI, TOI, form and games-played group; the gap
  sat on two-sided lines, and the market was calibrated there (priced 42.5%,
  actual 42.7%; where the market was 15+ above the model, actual 48.6% vs
  model 29.8%).
  - Old models (10-10..11-01 morning, 2,936 two-sided): model 37.2% vs actual
    42.7%, log loss 0.6598 vs market 0.6386; picks the market rated far above
    the model had fewer games, no prior-season rate and low team shots.
    Causes already fixed: early `team_d10_sf_per_game` near 14 until the
    10-15 repair (`c421f583`; about 27 after), and no prior-season own rate
    (this item's goals + assists cutover).
  - Goals + assists model (11-01..11-04, 491 two-sided): model 41.2% vs actual
    42.8% vs market 43.2%; log loss 0.6356 vs market 0.6340. Unders: model
    65.9%, won 65.0%; Overs: model 59.0%, won 62.1%. Four dates only.
  - WATCH (weekly from 11-09): two-sided gap and log loss vs market for the
    current model; if Overs keep winning above confidence, test the untested
    inputs listed above (market totals once enough captures exist, lineup and
    PP-unit news), not a calibration layer (operator preference 2026-11-05).

### P2.38 Daily input watch surfaces input problems without being asked

- Status: **IMPLEMENTED 2026-10-28** (operator request after the P2.29 and
  P2.37 finds, each of which began with a question about one player's
  price). Contract: Comprehensive Daily Capture Contract, "Input watch".
- First run on 10-28 (run `nhldaily_20261028T152746014617Z_010151fb`,
  replayed after the fact): 3 flags (one player with attempts below shots in
  Points and SOG: Studnicka, whose attempt rate averages fewer games than his
  shot rate; and two 10-27 games without attempts, since backfilled). The
  explainer put McDavid first (Under 1.5, model 68% vs market 46%: at the
  model's ceiling, recent scoring outside the training range) and Draisaitl
  in the top ten for the same reason.
- SOG training ranges added 2026-10-28: the frozen SOG model's training frame
  had never been saved (the freeze kept it in memory and recorded only its
  SHA-256). `freeze_nhl_sog_hgb_count_model.py --rebuild-training-frame`
  rebuilt it read-only: SHA-256 `4042e31c…` equals the contract, 90,598
  rows, identical mean prediction. Kept locally beside the model
  (`training_frame_rebuilt.csv.gz`, `training_frame_rebuild_receipt.json`);
  ranges in `backend/nhl/config/sog_hgb_training_feature_ranges.json`.
  First finding: `league_prior` (last season's league SOG/60 by position)
  keeps falling (D 4.19 -> 4.11 -> 3.95 for 2026; F 7.35 -> 6.75 -> 6.68),
  below anything the model trained on; trees score it as the 2025 value.
  Reported, not flagged (constant all season); consistent with P2.33's
  known early-season low bias.
- Weekly tracking added 2026-10-28 (operator request): the weekly report's
  "Model vs market by gap" table gives season-to-date and week W-L, model
  and market probability, and log loss for both, by lane, gap band (model
  10+ below, within 10, 10-15 above, over 15 above) and side, on two-sided
  lines from 2026-10-10 (`gap_bands.csv` in the weekly data folder). The
  market probability comes from `two_sided_lines.load_evidence`
  (`market_p_over`, median of each book's own no-vig P(over)). Test build
  through 10-27 reconciles to the two-sided totals (Points 4,717, SOG
  3,127). This is how P2.29 is observed from now on.
  Since 2026-10-28 the table also has a `sog formula` lane (operator
  request): the Poisson formula, production rows before 10-25 and
  `sog_poisson_formula_shadow` latest-pregame rows after
  (`sog_shrunk_rate_shadow.latest_pregame_rows`, the selection `grade_slate`
  already used). It appears only in the gap table, not in the improvement
  log. Test build through 10-27: formula over-15 Unders 266-117 (69.5%) vs
  market 56.5%, model 78.2%; log loss 0.621 vs 0.625.
  Same days, HGB production vs formula shadow, 10-25..10-27 (3 dates, from the
  weekly row cache): beyond 10 points HGB went 67-28 (over-15 Over 21-9,
  Under 8-5; 10-15 Over 12-6, Under 26-8) against a market near 56%; the
  formula's beyond-10 picks went 141-110, about the market's rate (its
  over-15 Unders 46-33, 58% vs market 58%). Within 10 both track the market.
  Three dates: direction only.
- Noticed while building: HGB promotion gate J reads `PASS` from
  `operational_promotion_gates.json` and the integration-proof hash check
  can only confirm it, never revoke it (`points_hgb_promotion.evaluate_promotion`),
  so a scorer or CLI edit without refreshed evidence would not stop the
  Points lane. Evidence was refreshed for both 10-28 edits. Not changed.

### P2.37 Shot attempts are dropped for whole games; the Points scorer reads unknown as 0

- Status: **RESOLVED 2026-10-28** (per-skater rule live, unknown attempts no longer scored as 0, 2026 backfill committed).
- Source rule: `points_attempts_source.derive_attempts_from_final_pbp` takes
  attempts from the final play-by-play only when every skater's PBP shots on
  goal equal the boxscore, else the whole game stays NULL. 29 of 198 2026
  games are all-NULL, still happening (10-27: 2026020191, 2026020192).
  In the retained failed sources only 1-8 of 36 skaters mismatch (or one
  event has an invalid shooter in 2026020191); the rest are discarded.
- Effect: `attempts_d10_per60` averages the player's non-NULL games, so it
  is NaN only when all recent games are NULL (0.7% of rows); the scorer then
  fills 0 (`fill_zero`), reading the player as never attempting a shot.
  Nugent-Hopkins 10-28 (3 games, all NULL): attempts 0 and a deflated team
  shot share made Under 0.5 a -132 fair price; with his attempts at 1.9x
  his SOG rate and share per game played the model gives Over +123 vs
  Under (market Under +105).
- Correction: accept attempts per skater whose PBP SOG reconciles (drop only
  mismatched skaters and invalid-shooter events), backfill the NULL 2026
  games through the governed source path, and stop scoring an unknown
  attempt rate as 0.
- **Code built 2026-10-28 (`9a9cea24`).** `reconcile_attempts_per_skater`
  in `points_attempts_source.py` (goalie attempts skipped; the 10-27
  "invalid shooter" was Montreal's goalie); the seeder records unresolved
  skaters; the HGB scorer imputes an unknown attempt rate as SOG rate x
  1.993 (2023-24 training median; training had no unknown attempts beside
  a known SOG rate). Integration evidence refreshed: gate J PASS, HGB
  promotion READY. Live from the next daily run.
- **Backfill preview 2026-10-28 (read-only, no writes).**
  `backend/nhl/scripts/backfill_nhl_shot_attempts_per_skater.py`; receipt
  `artifacts/analysis/nhl/points_attempts_source_validation/per_skater_backfill_20261028T191323Z/`
  (`candidates.csv` SHA-256 `c48a16db8b36978d8a636cea4dd5294a3d192dc6e8d9b4762b35800441e6a809`).
  1,044 NULL rows in 29 games: 953 fillable (855 positive, 98 verified
  zero; none below the player's SOG), 91 stay NULL (skater SOG does not
  reconcile). 22 games' official responses fetched, 7 reused from retained
  diagnostics. 17 dates.
- **Write pass awaits operator approval:** `--commit --preview <dir>
  --preview-sha256 c48a16db…` reruns the daily seeder per date (ingestion
  login) then `nhl.promote_skater_game_log_protected_fields(date)` (NULL
  fills only) and verifies each date against the preview. Run outside the
  daily run windows.
- **Backfill committed 2026-10-28 12:28-12:32 PT (operator-approved).**
  All 17 dates: seeder exit 0, protected promotion filled exactly the
  previewed rows (953 of 953; 0 mismatches; no PP-TOI fills), no attempt
  conflicts. Read-only after-check: 91 NULL attempts remain in 2026 (19
  games), all unreconciled skaters. Receipts:
  `per_skater_backfill_20261028T191323Z/commit_receipts.json` (SHA-256
  `c425519a9753663f6e5ce923fba0b0e102431b7deddd53b527ccdaffbba0f450`); console log `tmp/attempts_backfill_commit.log`.

### P2.36 Daily performance summary shows a two-sided line level for SOG and Points

- Status: **CLOSED 2026-11-29 — natural evidence** (operator "Yes, close them").
  The open risk below occurred: after the fixed blends retired (2026-11-16)
  production SOG left every two-sided measurement from 11-17; fixed 2026-11-29
  by finding production SOG from its own feature-input capture (P2.59,
  `production_sog_run`), and the 2026-11-28 weekly evaluation rebuilt with it
  (SOG two-sided week 1,870 picks, season 3,678). The WATCH item (split the
  season columns at model changes) is met: the 11-28 report's tables cover the
  current production models only (SOG HGB V2 from 2026-11-15, Points from
  2026-11-16), with retired models labelled in the gap table. Prior status:
  **IMPLEMENTED 2026-10-28.** The operator noticed SOG 2.5/3.5 win
  rates in the daily summary (78.7% / 91.4% on 10-27) far above the
  executable-line evaluations. The summary graded every prediction; the
  evaluations keep only lines with a two-sided quote. The summary now shows both
  levels (contract: Comprehensive Daily Capture Contract, "Two-sided line
  level").
- Evidence (10-27): SOG all 936-246 (79.2%), two-sided 319-156 (67.2%, 475
  picks); 3.5 360-34 -> 81-18; 2.5 310-84 -> 109-63. Points HGB all 1036-146
  (87.6%), two-sided 474-127 (78.9%, 601 picks). Both equal the manual export
  check. "Any line quoted" (71.3% for SOG) was rejected as the level: the extra
  picks are mostly Over-only alternate lines where our pick was the Under.
- Also fixed: the export's names and production-capture paths used the working
  directory; they now use the repo root.
- Weekly evaluation (2026-10-28, operator request): the report shows
  production SOG and Points HGB on two-sided lines (quality, line x side,
  flagged segments) for the week and season from 2026-10-10, and the
  improvement log flags two-sided segments as separate entries
  (`docs/nhl/model_promotion_rules.md`). Season 10-10..10-27: SOG all 78.2%,
  two-sided 2,040-1,087 (65.2%, 3,127 picks); Points HGB all 85.7%,
  two-sided 3,519-1,198 (74.6%, 4,717 picks). 10-08/10-09 have no
  timestamped production candidates; 10-18 has zero two-sided picks (its only
  odds snapshot was taken after the predictions).
- WATCH, due with the week ending 2026-11-28 report (built 2026-11-29):
  split the season columns at each production model change (SOG
  `NHL_SOG_COUNT_HGB_V1` from 2026-10-25; Points goals + assists from
  2026-11-01). Operator 2026-11-08: keep the columns as they are until the
  current models have enough slates. By 11-28 SOG has 5 weeks and Points 4
  of current-model data (roughly 6,000+ and 9,000+ two-sided picks at this
  week's rates); 4 weeks also matches the P2.46 shadow promotion window.
- Resolved 2026-11-29 (was open): production SOG prediction timestamps came
  from the slate's latest fixed-blend shadow capture; when that lane stopped
  (11-16) the SOG level went missing. They now come from the production
  feature-input capture (`sog_feature_inputs`).

### P2.35 Puck Line lane: frozen; keep-or-drop decision in early December

- Status: **DONE 2026-12-06 — DROPPED (operator: "drop puck line"; plan approved "Approve as planned").** From the
  2026-12-07 slate the daily path no longer scores or grades Puck Line; all history kept. Contract: Comprehensive Daily
  Capture Contract ("Puck Line lane dropped").
  - Switch: `puck_line_stopped_from_slate: 2026-12-07` in `backend/nhl/cross_market_shadow/activation_v1.json`
    (remove it to turn the lane back on; both parameter files kept). Capture writes no Puck Line files and records
    `puck_line_lane: DROPPED`; capture grading, postgame reconciliation (header-only `graded_puck_line.csv`, so
    certificates are unchanged), the station export and the daily summary ("Dropped by the operator 2026-12-06")
    treat the lane as dropped, never as missing. A capture without the drop record still fails closed. Captures
    before 2026-12-07 grade and regrade as before. Odds pull unchanged (Puck Line prices still observed).
  - Correction to the note below: V1 did feed an upload. The station export sent the V1 reference's -1.5/+1.5
    `spread` rows (12 rows in the 2026-12-06 14:35 ET upload); no station Puck Line bets in the 11-28..12-05 dailies.
    Those rows stop with the drop (operator approved).
  - Evidence: rehearsal of the 2026-12-06 14:35 ET capture (state `00db202a`) with the drop in effect
    (`tmp/pl_rehearsal/rehearse.py`): all eight Moneyline files byte-identical to the real package, capture and
    grade packages verify with no Puck Line files, upload Moneyline rows identical, 0 spread rows. Tests:
    `backend/nhl/tests/test_puck_line_lane_drop.py` (new) plus drop cases in the 8rain adapter/export and
    daily-summary tests; NHL suites 1,674 passed. The 9 failures in that run are unrelated and were already there
    (SOG prediction-only lane retired in the capture script, saves refit DSN missing in tests, HGB frozen-contract
    hash); recorded below.
  - Deferred: `test_nhl_cross_market_daily_readiness.py` (2) and `test_nhl_prediction_only_entry_points_v1.py`
    (one case) still expect the SOG prediction-only lane that the capture script now marks RETIRED; the other
    prediction-only cases need `SAVES_REFIT_HISTORY_DSN`; `test_nhl_points_hgb_per_game_source.py` (2) fail on
    `HGB_FROZEN_CONTRACT_MISMATCH`. Not Puck Line; tests need updating to current behaviour.
  Was: DROP DECIDED 2026-12-06. Before that: FROZEN 2026-10-26 (operator decision); decide by the weekly
  evaluation of 2026-12-06. No further model development. Both models keep
  scoring and grading automatically: reference
  `NHL_STANDARD_PUCK_LINE_SIMPLE_BASELINE_V1` and challenger
  `NHL_PUCK_LINE_SHOT_PRIOR_CHALLENGER_V2`. Puck Line prices arrive in the same
  mainline odds pull as Moneyline, so keeping the lane costs no extra credits;
  neither model feeds an upload.
- Evidence so far (168 graded regular-season games, 2026-09-29..10-25, consensus
  of about 20 books per game, no-vig, latest pregame price; favorite -1.5
  side): favorite covered 38.1%, books priced it at 37.0% on average. Log loss
  books 0.656, constant 38% guess 0.665, reference V1 0.672; Brier 0.232 /
  0.236 / 0.237. Pick accuracy books 61.9% (same as always taking +1.5), V1
  64.3%. Book prices span only about 0.29-0.55 and sort games weakly. The two
  models pick differently on 31 of 168 games (V2 right 11, V1 right 13).
  Season W/L through 10-24: V1 64-91, V2 62-93.
- Decision rule (adapted from the retirement rule in
  `docs/nhl/model_promotion_rules.md`): over the 8 weekly evaluations ending
  2026-12-06, if neither model beats the books' consensus on paired log loss
  and Brier (95% date-clustered interval excluding zero) in any week, propose
  dropping the lane: stop daily Puck Line scoring and grading, keep all
  history. Otherwise keep it frozen and recheck at the next 8 weeks.
- Not covered by the weekly report yet: Puck Line probability quality and the
  book comparison are computed ad hoc from the cross-market grade packages
  (`graded_puck_line_market_results.csv`, `graded_puck_line_v1_v2_paired_results.csv`).

### P2.34 Skater log SOG differs from the official outcome on about 1% of player-games

- Status: **RESOLVED 2026-10-29 — no change; rule documented.** Operator decision: grade on the first official count in the reconciliation package (book-style settlement); no regrade. Rule: Comprehensive Daily Capture Contract, "Stat corrections" paragraph beside the void-game rule. Logs keep the corrected count for model inputs. Original note: for 10-08..10-24,
  42 of 4,464 player-games (28 games) have `skater_game_logs_raw.shots_on_goal`
  one shot above or below the reconciliation package's `official_sog`
  (source NHL_OFFICIAL_GAMECENTER); most likely the official stat was corrected
  after the logs were captured. Grading uses official outcomes and is not
  affected. Model inputs (production d10 rate, SHRUNK_180, the P2.33 HGB
  features) read the logs, so a stale value stays in the rate windows.
- Next: confirm the direction (log stale vs official stale) on a few games
  against the current gamecenter boxscore, then decide whether routine
  ingestion should refresh SOG for recent games. Needs operator approval before
  any write to populated log values.
- **Direction checked 2026-10-29 (read-only): the logs are current; the
  graded official value is the stale one.** The statement above that grading
  is unaffected is wrong. Regular season 10-08..10-28: 53 of 5,400
  player-games (38 games) differ by one shot. Against today's gamecenter
  boxscore, the log matches in 52 and the package's `official_sog` in 1
  (10-28, game 2026020202, player 8479442: log 3, official 4, boxscore now 4).
  - Mechanism: reconciliation grades from the boxscore preserved by its
    acquisition run (the morning after, about 13:55Z; 10-28 ran at 04:50Z),
    and the package is immutable. The NHL corrects shot counts after that.
    Re-seeding overwrites `skater_game_logs_raw.shots_on_goal` from the
    staging table (`run_nhl_postgame_reconciliation.py` and `cli.py` promote
    with `shots_on_goal = EXCLUDED.shots_on_goal`), so the logs pick up the
    correction. Example: game 2026020117, player 8477951 — the preserved
    response (`request_runs/2026-10-15/nhlpostgameacq_20261015_20261016T135504068393Z_3077919a`)
    has 1, today's boxscore and the log have 2. Model inputs are therefore
    not stale; no log write is needed.
  - Grading impact: 159 graded production SOG picks fall on these
    player-games; 33 change result under the current count (16 WIN→LOSS,
    17 LOSS→WIN, net +1 win). Points and Saves are not checked here.
  - No NHL contract stated whether grading follows the first official
    observation or later NHL corrections; decided 2026-10-29 (see Status). Local working files:
    `tmp/p2_34/` (git-ignored).

### P2.33 Fitted SOG count model (HGB Poisson): research candidate

- Status: **PRODUCTION SOG since 2026-10-25 (operator decision; route A
  shadow period waived, recorded in `docs/nhl/model_promotion_rules.md`).**
  Formula and SHRUNK_180 are shadows; rollback `NHL_SOG_SCORER=poisson_baseline`.
  Operator question: why is production SOG a formula? It was a fitted ordinal
  LightGBM (`sog_player_denali_pairings_ordinal_v1`, `denali_blend/phoenix_v2`)
  until commit `5b2c6505` (2026-03-01) cut over to the Poisson baseline; the
  reason was not recorded (benchmark tools `benchmark_sog_ge4_vs_poisson.py`
  were added the day before).
- Script `backend/nhl/scripts/research_nhl_sog_hgb_count_model.py`, output
  `artifacts/analysis/nhl/sog_hgb_count_model/2026-10-25/` (git-ignored;
  regenerate by running the script). HistGradientBoosting, Poisson loss, the
  Points HGB settings (selected over three slower/deeper configs on an inner
  split: fit season 2024, validate 2025-10..12). 20 strict-prior features
  from cleaned regular-season logs: 5/10/20-game, season and prior-season shots
  per 60, SHRUNK_180 rate and lambda, TOI (5, 10, season), PP TOI, attempts per
  60 (10, 20), games this season, rest days, team shots for and opponent shots
  allowed (last 10), position and home.
- **Out of sample, 2026-01-01..04-15** (fit on 2024-10-04..2025-12-31,
  66,385 rows; 24,213 test rows, same rows for all): Poisson log loss PROD
  1.5811, SHRUNK_180 1.5390, HGB 1.5301. Paired HGB - PROD -0.051 (95%
  date-clustered interval -0.056 to -0.046); HGB - SHRUNK_180 -0.0089
  (-0.0112 to -0.0066). Slope 0.73 / 1.06 / 1.02. Brier 1.5 .219/.212/.209,
  2.5 .151/.146/.144, 3.5 .083/.080/.080. W/L 1.5 65.8%/66.9%/67.5%, 2.5
  78.8%/79.6%/79.6%, 3.5 89.6%/90.1%/90.0%.
- **2026 live slates, 10-08..10-24** (model fit on all of seasons 2024-2025;
  4,395 player-games paired with governed production rows, graded against
  official SOG; production lambda recovered from its P(over 1.5)): log loss
  production 1.5807, SHRUNK_180 1.5490, HGB 1.5415; HGB - production -0.039
  (-0.050 to -0.028), HGB - SHRUNK_180 -0.0075 (-0.0131 to -0.0020). HGB runs
  slightly low early in the season (mean 1.50 vs 1.53 actual, slope 0.94).
  On 10-18..10-24 (1,497 rows with arm grades) arms C 1.5709, D 1.5718,
  G 1.5886 are all behind SHRUNK_180 (1.5543) and HGB (1.5486).
- What drives it (permutation importance on the test window): SHRUNK_180
  lambda by far, then prior-season rate, 20-game rate, recent TOI, shot
  attempts, opponent shots allowed. Most of the gain over production is the
  shrunk rate; the model adds a smaller, consistent improvement on top.
- **Early-season bias check, 2026-10-25** (`level_bias_check` in the research
  script, output `level_bias_check.csv`). The low bias is not early-season
  dynamics: it is season-level drift. League shots per 60 fall from season to
  season (October 5.96 / 5.71 / 5.54 for 2024 / 2025 / 2026), so the model
  carries the training season's level relative to the prior-season league
  rate. Bias (log loss): replay 2025-10..11-15 fit on 2024 -3.9% (1.5487);
  test 2026-01..04 +0.2% (1.5301); 2026 slates -1.7% (1.5315). Candidates:
  a league-level-to-date offset (strict prior, shrunk with 20,000 minutes)
  cut the bias to -2.4% / +1.5% / -0.5% but log loss was no better on any
  split (1.5492 / 1.5305 / 1.5308); doubling the latest season's weight
  changed nothing material. No candidate improved log loss, so the base recipe
  is frozen unchanged and the live shadow measures the bias.
- **Frozen and live as a shadow, 2026-10-25** (operator-approved; production
  unchanged). Shared features: `backend/nhl/sog_hgb_features.py` (used by the
  research script, the freeze script and the shadow). Freeze:
  `backend/nhl/scripts/freeze_nhl_sog_hgb_count_model.py` fit on every
  eligible regular-season skater-game of seasons 2024-2025 (90,598 rows,
  2024-10-04..2026-04-15) and wrote
  `artifacts/analysis/nhl/sog_hgb_count_model/frozen_2026-10-25/`
  (`nhl_sog_count_hgb_v1.joblib`, SHA-256 `f7bf625d...ae392`, and
  `shadow_contract.json`). Both files are committed (force-added with operator
  authorization, 2026-10-25); the shadow refuses any other artifact (SHA
  pinned in `sog_hgb_count_model.py`). Shadow:
  `backend/nhl/sog_hgb_count_model.py`, model `NHL_SOG_COUNT_HGB_V1`,
  daily-run lane `sog_count_hgb_shadow` (non-blocking, after the SHRUNK_180
  lane), read-only history (seasons s-2..s), captures under
  `artifacts/operational/nhl/sog_count_hgb_shadows/`, graded in postgame
  learning (`sog_count_hgb_shadow_grade`, per capture and latest pregame) with
  the same grader as SHRUNK_180, a daily-summary section and the weekly row
  `shadow: HGB count model (latest pregame)`. Players without qualifying
  history keep production expected shots. Dry run on 10-24 (tmp only):
  slate features equal the history-built features on 426 of 430 player-games;
  the other 4 are players with under 20 games in 2024-2026, whose research
  windows reached 2023 games (outside the live s-2..s horizon). 998-292 vs
  production 990-300, paired count log loss -0.045.
- **Cutover to production, 2026-10-25** (operator-approved). The daily run's
  default scorer is `hgb_count`: the formula scores first
  (`sog_predictions_wide_formula.csv`), then
  `sog_hgb_count_model.build_production_predictions` rescores the same
  player-games into the production file with the formula's column layout.
  Production identity `hgb_count / NHL_SOG_COUNT_HGB_V1` flows through the
  `legacy_sog` lane evidence, `nhl.predictions`, the 8rain export
  (`NHL_SOG_COUNT_HGB_V1` model identity) and grading (`PRODUCTION_SOG_SCORERS`
  accepts both identities; a cutover-day slate with formula and HGB runs uses
  each player-game's latest pregame run). Formula shadow lane
  `sog_poisson_formula_shadow` (`backend/nhl/sog_formula_shadow.py`), graded
  and reported with the other count shadows; the weekly report lists it as
  `shadow: Poisson formula (latest pregame)`. Dry run of the production step on
  10-24 (tmp only): identical layout, 545 model rows and 3 formula fallbacks,
  equal to the shadow dry run to 4e-16; 998-292 vs the formula's 990-300.
  Rollback: `NHL_SOG_SCORER=poisson_baseline`.
- Next: watch the first live runs (lane `legacy_sog` evidence, the 8rain SOG
  file, next-day grading); track the season-level bias and both shadows in the
  weekly report.
- 2026-11-03 spike-game and short-history check (from the Frondell 11-02
  projection: 2.73 shots after a 9-shot game and a 12-game prior season at
  10.2 per 60; he took 2). Read-only, scratch in `tmp/`. Held-out test: refit
  on season 2024 plus season 2025 before game 590 (about 2026-01-01), scored
  the rest of season 2025 (25,723 rows, actual/predicted 0.99). Spike (last 5
  games: top game 5+ shots and 45%+ of the shots): 1,588 rows at 1.02, 253
  projections of 2.5+ at 1.07, so no overprediction. Prior-season 1-20 games
  with a 2.5+ projection: 1 row, so that combination is outside the training
  data. Live 2026 (8 morning runs 10-26 to 11-02, 1,822 graded rows, 0.99):
  spike 115 rows at 0.95; 2.5+ projections with 50 or fewer prior-season games
  10 rows at 0.69 (pred 2.9, actual 2.0, 2 of them Frondell). No change.
  Watch: high projections of players whose prior-season rate comes from a short
  NHL stint; recheck at month end with more rows.

### P2.32 Production SOG model review: what drives the predictions

- Status: **CLOSED 2026-11-29 — superseded** (operator "Yes, close them"). The
  route A decision below never came due: SHRUNK_180 was retired 2026-11-16 with
  the other SOG shadows (P2.59), the closest of them but still worse than V2
  (+6.72 x1000 at 1.5, interval [3.16, 10.14]; worse in all three weekly Brier
  checks). Production SOG is HGB V2 (P2.33, P2.51). Prior status: **REVIEWED
  2026-10-25; SHRUNK_180 live shadow added 2026-10-25 (production unchanged).** Operator priority: raw output before
  calibration.
- What production SOG is: no fitted model. `score_sog_poisson_baseline.py`
  computes expected shots = `d10_sog_per60` x `d10_toi_min_avg` / 60 (d20,
  d5 and season fallbacks) and a Poisson ladder for 1.5/2.5/3.5. The rate is
  computed in `export_sog_denali_pregame.sql` (total SOG / total TOI over the
  last 10 logged games); TOI comes from `fill_sog_toi_features_for_slate.sql`
  into `nhl.training_features_nhl_sog_enriched_pregame_v2`.
- Finding 1, the main one: the expected-shots number is too spread out. Graded
  10-08 to 10-24 (3,896 player-games joined to their feature inputs; the
  formula reproduces every stored lambda): mean is right (1.55 predicted vs
  1.53 actual) but low predictions run low (+0.22 shots under 1.0) and high
  ones run high (-0.39 at 2.5-3.0, -0.54 at 3.0-3.5, -0.97 above 4.0);
  slope of actual on predicted 0.74. The spread comes from the 10-game shot
  rate (rate quintiles: 0.70 vs 0.91 actual at the bottom, 2.63 vs 2.22 at
  the top), not from TOI (TOI quintiles agree). This explains the weekly
  report's overconfident SOG Overs (improvement log IMP-001..005, 007) and
  underconfident mid-band Unders (IMP-009..012).
- Direction, in-sample only: a 20-game rate shrunk toward the league rate
  with 60-120 prior minutes gives slope ~1.0 and Poisson log loss 1.5454 vs
  1.5715 (MAE 1.022 vs 1.034). Needs out-of-sample confirmation (2025 season
  replay, `replay_sog_poisson_base_season.py`) and a paired comparison with
  the existing shrinkage shadow arm `C_MULTISEASON_SHRUNK_PLAYER` (and D, G).
- Finding 2, window hygiene: neither window filters game type or season.
  2026 preseason logs are in the window (2,312 rows, 65 games, 09-19..09-26),
  and 100 of them have SOG with no TOI, which adds shots without minutes to
  the rate. The rate window (last 10 logged games) and the TOI window (last
  10 games with TOI) can differ. Effect on 10-08+ predictions is small and
  shrinking; it mattered for the first weeks.
- Finding 3: Poisson spread is only mildly narrow (variance about 1.2x the
  mean); the expected-shots number, not the distribution, is the problem.
- **Out-of-sample validation, 2026-10-25** (read-only;
  `backend/nhl/scripts/research_nhl_sog_shrunk_rate.py`, output
  `artifacts/analysis/nhl/sog_shrunk_rate/2026-10-25/`). Recipes rebuilt
  strict-prior from `skater_game_logs_raw`: PROD (production formula),
  CLEAN10/CLEAN20 (regular-season games with TOI only; 10/20-game rate) and
  SHRUNK(k) (CLEAN20 rate pulled toward the prior season's league rate by
  position, F 6.75 / D 4.11 per 60, with k prior minutes; exposure = mean TOI
  of the last 10 cleaned games). k chosen on 2025-10..12 (best 180), scored
  on 2026-01..04 only (24,208 player-games): Poisson log loss PROD 1.5814,
  CLEAN10 1.5816, CLEAN20 1.5542, SHRUNK_180 1.5391; paired SHRUNK - PROD
  -0.042 (95% date-clustered interval -0.048 to -0.037); slope 0.73 -> 1.06;
  Brier better at 1.5/2.5/3.5 (.219/.151/.083 -> .212/.146/.080); W/L at
  1.5/2.5 65.7%/78.8% -> 66.9%/79.6%. Window hygiene alone (CLEAN10) changes
  nothing in 2025 (no preseason logs that season); the 20-game window and the
  shrinkage carry the gain.
- **2026 paired, 10-08..10-24** (4,114 player-games, 17 slates, same rows for
  all): log loss production 1.5847, SHRUNK_180 1.5536 (paired -0.031,
  interval -0.041 to -0.021), arms C 1.5649, D 1.5638, G 1.5704. C and D
  over-shrink (mean 1.63 vs 1.55 actual, slope 1.15-1.21); SHRUNK_180 is
  centered (1.563 vs 1.554, slope 1.02).
- **Live shadow added 2026-10-25** (operator-approved; production unchanged).
  `backend/nhl/sog_shrunk_rate_shadow.py`, model
  `NHL_SOG_SHRUNK_RATE_K180_V1`. Daily-run lane `sog_shrunk_rate_k180_shadow`
  (non-blocking, after the structural-correction shadow) reads strict-prior
  logs read-only from `nhl.skater_game_logs_raw` (seasons s-2..s, game_date <
  slate), scores the exact production-scored player-games and writes an
  immutable package to
  `artifacts/operational/nhl/sog_shrunk_rate_shadows/season=/slate_date=/run_id=/model=NHL_SOG_SHRUNK_RATE_K180_V1/`
  (predictions with production and shadow lambda/p_over per line, the window
  inputs, manifest with league prior and history SHA, deterministic replay,
  SHA256SUMS). A player with no qualifying history keeps production expected
  shots (`shadow_source = NO_CLEAN_HISTORY_PRODUCTION_FALLBACK`). Postgame
  learning grades it (`sog_shrunk_rate_k180_shadow_grade`): per capture, and
  `latest_pregame` (each player-game from its latest capture, paired with
  production on the same rows). The daily summary has a "SOG Shrunk-Rate
  (K=180) Prospective Shadow" section and the weekly evaluation lists
  `shadow: SHRUNK_180 (latest pregame)`. Dry run on 10-24 (tmp only): matches
  the research recipe to 1e-15 on 430 player-games; 998-292 vs production
  990-300, paired count log loss -0.053. First live capture: next daily run.
- Next: route A. Promotion decision only after 4 weekly evaluations and
  2,000+ paired lines (earliest after the week ending 2026-11-21).

### P2.30 All-candidate export writes the stat count into outcome_side

- Status: **FIXED 2026-10-24** (operator-approved). `_emit` in
  `export_nhl_all_candidate_evaluation.py` had set `outcome_side =
  str(outcome)` since the exporter was added, so SOG and goalie-saves rows
  carried the stat count (about 78k settled SOG rows and all saves rows in
  the 10-24 export). Points rows use their own path and were correct.
  Moneyline (HOME/AWAY) and puck-line (margin-class) labels were correct and
  are unchanged.
- Fix: new `_outcome_side` returns OVER/UNDER when the outcome and line are
  numeric, otherwise the existing label. Test:
  `test_count_prop_outcome_side_is_the_side_not_the_stat`. Existing export
  directories are not rewritten; regenerate an export to get corrected
  sides, or grade older exports from `outcome_value` against the line. No
  repository reader used this export's `outcome_side` for props (the
  Moneyline favorites analysis reads HOME/AWAY, unaffected).

### P2.31 HGB Points was trained on a PP-TOI feature that did not measure PP time

- Status: **AUDITED AND RESEARCH REFIT EVALUATED 2026-10-24; no production
  change** (refit authorized as research only). This
  is the likely cause of the P2.29 plus-money-against-model losses after the
  10-15 input repairs.
- Definition and units match: live and training both use
  `export_nhl_points_hgb_features.build_features`, mean of
  `pp_toi_minutes` over the latest ten strict-prior games within 120 days
  (minutes; NULL games skipped). TOI units agree (median 16.6 training, 15.9
  live).
- Values do not match. The frozen 2023-24 training feature (90,486 rows) is
  nearly constant: median 0.31 min, p99 0.82, PP share of TOI about 2%. The
  later official shift-chart corrections (71,627 rows, applied to the
  database; plus the 32 in P1.2) give median 0.96, p99 4.13, mean 1.22, and
  correlate only 0.22 with the frozen values, so the training feature was
  wrong source data, not a unit scale. The 2025 holdout was evaluated on
  near-correct values (median 0.96), already outside the fit range. Live
  2026 (10-15 on): median 1.48, p99 4.93; 48% of live rows exceed the
  training p99.
- Effect: on live regular skaters (TOI 17+), the frozen model gives the same
  P(over 0.5) for PP 0.8 through 5.0 minutes (0.452); the whole PP effect is
  under 2pp. Graded 0.5 Unders since 10-15 by PP time: 2-3 min model 62% vs
  won 55%; 3-4 min 60% vs 52.5%; 4+ min 56% vs 48% (market 47%). Half of the
  4+ min Under picks are plus money against the model.
- NULL handling: training had 2,038 NULL PP rows and no zeros; the fit and
  live scorer both fill NULL with 0 before scaling, so 0 is outside the
  training range. Live: 21% of rows have NULL PP; 536 have no history at all
  and 217 (6%) have TOI history but NULL PP minutes, a current-season source
  gap still to trace.
- A corrected refit would need: (1) rebuild the 2023-24 training matrix and
  2025 holdout from the corrected database with the live `build_features`,
  so training and live share one code path; (2) the corrected
  `attempts_d10_per60` source (46,379 rows committed 2026-10-16; 7,829
  unresolved rows stay NULL) and official team shots (V2 repair); (3) an
  explicit missing-value rule instead of fill-zero (HistGradientBoosting
  accepts NaN natively), applied identically live; (4) the 326 unreconciled
  and 2,038 NULL PP rows kept NULL; (5) trace the live NULL-PP rows; (6)
  evaluate on the 2025 holdout and the graded 2026 rows against V1 and the
  market (including the P2.29 cohort) under the existing promotion gate
  before any production change.

## Verified Complete — Do Not Reopen

- **VERIFIED COMPLETE:** the 32 verified 2023–25 PP-TOI corrections
  (`DUPLICATE_SHIFT_INTERVAL`), applied 2026-10-19 through the guarded
  SQL-editor block, with before/after receipts and an independent restricted
  read-only check (`backend/nhl/research/POINTS_PP_TOI_32_CORRECTION_EXECUTION_2026-10-19.md`).

- **VERIFIED COMPLETE:** 46,379 2023–24 shot-attempt corrections;
  34,108 2025 shot-attempt corrections; and 3,204 2026 shot-attempt
  corrections. Each retained execution report records independent verification
  and a guarded idempotent retry with zero updates.
- **VERIFIED COMPLETE:** 71,627 historical PP-TOI corrections. The retained
  execution report records independent post-commit verification and a guarded
  retry with zero updates. The 32-row proposal above is a separate correction
  set and its current applied status is unverified.
