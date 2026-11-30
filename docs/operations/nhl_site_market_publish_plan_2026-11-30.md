# Plan: current NHL market rows on the site (P2.69, 2026-11-30)

Status: **PROPOSED. Step 0 live 2026-11-30 (`6c24c0fc`); step 1 applied 2026-11-30 (empty table); steps 2 and 3
done (published by the daily run from 2026-12-01); steps 4 and 5 live.** Operator 2026-11-30: "Plan the full fix".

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

## Step 1 files (APPLIED 2026-11-30 by the operator)

In `backend/nhl/sql/migrations/`; the operator runs them in the Supabase SQL editor:

1. `20261130_site_market_lines.sql`: one new table, its grants and six row-level policies, in one transaction.
   No existing table, role or membership changes; no data is loaded. Writes by the daily run's operations
   role are refused by the database once a game's `nhl.games.start_time_utc` has passed or is missing.
2. `20261130_site_market_lines_verify.sql`: read-only; all nine rows must read true.
3. `20261130_site_market_lines_rollback.sql`: drops the table only while it is empty.

Static tests: `backend/nhl/tests/test_site_market_lines_migration.py`. Applied in the Supabase SQL editor
2026-11-30; the operator's verify run and a second one through the read-only research login show all nine
rows true. The table is empty. The write-after-start refusal is not yet exercised (step 2).

## Step 2 result (2026-11-30, dry run only; no row written)

`backend/nhl/scripts/publish_nhl_site_market_lines.py` (dry run unless `--write`), tests in
`backend/nhl/tests/test_publish_nhl_site_market_lines.py`.

- Reused: `input_watch._candidates` and `_market`, `load_retained_quotes`, `best_prices`,
  `production_sog_identity`. `load_evidence` was not used as planned: it stamps quotes at the prediction's
  cutoff, before the run's own odds capture. The watch's version uses quotes up to now; same market rule.
- 11-28, quotes cut at the weekly evaluation's time: SOG 502 of 502 and Points 622 of 622 lines match, with the
  same market P(Over) on every one. At the run's real time: 1,254 rows on 13 games (newer odds, more lines).
- 11-30 11:30 run: 469 rows on 5 games, the input watch's own count. Largest gap 20.4 points, its largest pick.
- Best prices come only from the game's newest observation and skip placeholder pairs. 27 of 469 rows have one
  side priced.
- Long Overs look better than they are: 27 of 469 rows on 11-30 have a best price 15%+ above the market's
  number, all on Points 1.5/2.5 or SOG 2.5/3.5, none on SOG 1.5 or Points 0.5 (11-28: 72 of 1,254, one on SOG
  1.5). The proportional no-vig method overstates longshots.
- A slate where no book quotes both sides made `input_watch._market` fail; it now returns no market.
- Not yet tested: a real write, and the database refusing a started game.

## Step 3 result (2026-11-30)

- 469 rows on 5 games written at 14:00 PT and again through the daily run's own lane function at 14:01; the
  read-only login read back all 469 with the same values (best prices rounded to 4 decimals).
- Refused by the database (operations login, rolled back): inserting a row for OTT at NSH after its start,
  moving an open game's row to it, and truncating the table.
- Lane `site_market_lines` added after `input_watch`, non-blocking (capture contract "Site market lines"). NHL
  tests: 937 passed, 26 skipped. First scheduled run: 2026-12-01 5:45 AM PT; watch that slate before step 4.

## Steps 4 and 5 (live 2026-11-30 14:14 PT, `c20452b1`)

- API: `GET /api/nhl/market-lines?date=` (`fetch_market_lines`), every published row for the slate with names,
  teams and `published_at`; errors carry no connection detail. Its query, run through the read-only login,
  returned today's 469 rows (327 KB), every row with a name and team.
- Page: reads that endpoint for any date, no file fallback; shows the publish time, or "Lines not published yet
  for this date." SOG and Saves requests page until complete (the 200-player limit). The SOG evaluation card
  and its explanation are removed from the page (the component file stays, unused).
- Decisions (operator 2026-11-30, "I agree with decisions as listed"): API stays open behind the login page;
  no-vig market and best price with book; both sides; lines SOG 1.5 and 2.5 and Points 0.5; edges of 10+
  points marked "Check news" (the size was chosen by Claude; replaced the same day by watch reasons). Cards show each player's best positive-edge
  side that has a price. The table keeps all lines.
- Checked: helper (`frontend/src/shared/nhlMarketLines.js`) run in Node on today's rows; the top lists match the
  11:30 watch. The page itself has not been built or viewed (frontend packages are not installed here).
- Live check: the endpoint returns the database's 469 rows unchanged (5 games), CORS allows proppadia.com, the
  paged SOG request returns all 6 games. The operator's
  screenshots show the signed-in page with the right rows.
- First publish by a real daily run: the operator's manual run `nhldaily_20261130T223406028855Z_f1d433e8` (READY,
  145 credits) wrote 516 rows on 5 games at 14:37 PT, none refused; the live endpoint served them at once.
- "Check news" by edge size covered 17 of 20 listed plays. Operator 2026-11-30 "Yes, use reasons": column
  `watch_note` (`20261130_site_market_lines_watch_note{,_verify,_rollback}.sql`, applied 2026-11-30, verify all true) holds the same run's
  input watch reason, one per row: a Points 0.5 play the watch says to skip, an unexplained gap (same lane and
  side), or a role change the model is behind, ahead of or mixed on. The page shows it, plus "Thin market" for one
  or two books. On the 14:37 rows 10 of the 20 listed plays carry a watch reason (3 of them skips). Today's
  rows were republished with it through the operations login. The endpoint and page are live
  (`45370ef0`, 14:52 PT).
- Saves list fixed the same day (P2.70).
- Order: API and page in one push; until the API is live the page shows "Market lines could not be loaded."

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
5. **Lines shown:** SOG 1.5 and 2.5 and Points 0.5 only (recommended, given the longshot result), or all lines.
