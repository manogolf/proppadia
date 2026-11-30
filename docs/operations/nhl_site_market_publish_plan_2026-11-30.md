# Plan: current NHL market rows on the site (P2.69, 2026-11-30)

Status: **PROPOSED. Step 0 live 2026-11-30 (`6c24c0fc`); step 1 SQL written, not applied; nothing else built.** Operator 2026-11-30: "Plan the full fix".

## Facts (checked 2026-11-30)

- The page reads `{sog,points,saves}_with_market.csv` from the API's copy of the repo: last committed
  2026-03-07. The daily run refreshes them on the Mac only. `sog_eval.json` (SOG evaluation card) is from
  2026-02-05.
- Model rows already reach the database: the daily run loads SOG and Points into `nhl.predictions`. The
  market side does not.
- Publishing today's CSVs as they are would still show wrong edges:
  - Points `p_over_mkt` is not a no-vig price (Over + Under sum 1.07 on average, range 0.57 to 1.99); the
    top "edge" in today's file is +40 points.
  - SOG is no-vig, but the top edges are still +26 to +33 points. Cause not checked; exchange placeholder
    prices (P2.61) are the first suspect.
- `/api/nhl/sog` returns at most 200 players and the page asks once. Today it left out MTL at UTA entirely
  and most of CHI at WPG (17 rows).
- Past dates very likely fail because `backend/nhl/exports/odds_history/` is git-ignored, so the host has no such folder.
- The page is behind the site login; the API endpoints are not authenticated.

## Reuse

- Market price: `two_sided_lines.load_evidence` (median same-book no-vig, `HOLD_CAP` removes placeholders),
  the rule the weekly evaluation and input watch use.
- Prices: `report_nhl_sog_points_price_view.best_prices`. Model: the run's own production predictions.
- Writer: the NHL operations login, which already writes `nhl.predictions`. Reader: `proppadia_api_login`.
- The CSV writers stay as they are for the Mac-side readers (8rain candidates and others).

## Design

1. **Table `nhl.site_market_lines`**, one row per (game_id, player_id, prop, line): slate date, player and
   team, model P(Over) and model version, market P(Over) no-vig, book count, best Over/Under price and book,
   prediction and odds capture times, run id, published time. Two-sided lines only. SOG and Points first.
   Saves is left out: it has few two-sided lines, and its no-vig rule is not in `two_sided_lines`.
2. **Publish step** at the end of each odds run (5:45, 8:30, 11:30 PT), after the
   SOG and Points lanes finish. Replaces a game's rows only while that game has not started, so the last
   pregame rows stay. One transaction per game set. A failure is recorded in the run summary and never fails
   the daily run.
3. **API** `GET /api/nhl/market-lines?date=` returns every row for the slate plus `published_at`. Past dates
   read the same table, so the odds_history mount is no longer needed by the page.
4. **Page** uses that endpoint for SOG and Points, for today and past dates. It shows `published_at`, and
   "Lines not published yet" when there are no rows; it never falls back to a file. The SOG request pages
   until complete. The SOG evaluation card is hidden until it has a current source.
5. **Removal**, after a week of good runs: the API's two static mounts, and the committed CSV/JSON copies.

## Steps and owners

| # | Step | Owner | Rebuild |
|---|---|---|---|
| 0 | Hide old rows on the page (date check), as a stopgap (live 2026-11-30) | Claude, operator pushes | frontend |
| 1 | Migration, `_verify.sql` and rollback (table, RLS policies, grants to the two roles) | Claude writes, operator runs in the Supabase SQL editor | none |
| 2 | Publish script and tests; a dry run compares its rows with the weekly evaluation's market numbers for 11-28 | Claude | none |
| 3 | Wire it into the daily run; watch one slate | Claude, operator approves | none (local) |
| 4 | API endpoint and tests; inventory doc updated | Claude, operator pushes | API |
| 5 | Page change | Claude, operator pushes | frontend |
| 6 | Check on the live site: row counts vs the table, top edges vs the input watch | Claude | none |

Steps 4 and 5 can go in one push. Docs-only and later data updates cause no rebuild: rows change in the
database, not in the repo.

## Step 1 files (written 2026-11-30, NOT APPLIED)

In `backend/nhl/sql/migrations/`; the operator runs them in the Supabase SQL editor:

1. `20261130_site_market_lines.sql`: one new table, its grants and six row-level policies, in one transaction.
   No existing table, role or membership changes; no data is loaded. Writes by the daily run's operations
   role are refused by the database once a game's `nhl.games.start_time_utc` has passed or is missing.
2. `20261130_site_market_lines_verify.sql`: read-only; all nine rows must read true.
3. `20261130_site_market_lines_rollback.sql`: drops the table only while it is empty.

Static tests: `backend/nhl/tests/test_site_market_lines_migration.py`. There is no local Postgres server, so
the migration has not been executed anywhere; the verify query ran through the read-only research login
before the migration (first row false, as expected). After it is applied, add the table to the hosted API
inventory.

## Checks that must pass before step 5

- The published SOG and Points market P(Over) match the weekly evaluation's for the same slate.
- No line is published that fails `HOLD_CAP`; the largest edges are in line with the watch's top gaps.
- All games on the slate are present; a started game's rows do not change.
- The API login can read the table and cannot write it; the operations login cannot touch other tables.

## Operator decisions

1. **Access:** site-login page with an open API (as now), or also require a login on the new endpoint.
2. **Prices shown:** best price across all books (the members' view), or no-vig market only.
3. **Sides:** Overs only (as now), or both sides.
4. **Edges shown:** all, or capped with a "check news" mark above a size to be chosen. A rule on what members
   see only; no model change.
