#!/usr/bin/env python3
"""Publish one daily run's SOG and Points model and market rows to nhl.site_market_lines (P2.69).

Reads only retained files of the run: production predictions, schedule starts and odds
observations. No provider requests. Dry run by default; ``--write`` needs the NHL operations login.

- Market: the input watch's rule (median same-book no-vig P(Over) on two-sided lines, pairs summing
  above ``two_sided_lines.HOLD_CAP`` dropped), from quotes observed at or before ``as_of``.
- Best price: the highest decimal price per side across all books in the game's newest observation,
  leaving out a book's placeholder pair.
- Games: only those that have not started at ``as_of``. The database also refuses a write once a game
  has started, so the last pregame rows stay; each game is its own savepoint.
- Watch note: why the same run's input watch says to be careful with the model's side of the row
  (``watch_notes``), or none.

    ./bin/python backend/nhl/scripts/publish_nhl_site_market_lines.py --slate-date YYYY-MM-DD --run-id ID [--write]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))

from backend.nhl import input_watch, two_sided_lines  # noqa: E402
from backend.nhl.scripts import export_nhl_all_candidate_evaluation as candidate_export  # noqa: E402
from backend.nhl.scripts.report_nhl_sog_points_price_view import best_prices  # noqa: E402

OPERATIONAL = ROOT / "artifacts/operational/nhl"
RUNS = ROOT / "backend/nhl/data/processed/daily_runs"
LANES = {"points": ("player_points", input_watch.POINTS_LINES), "sog": ("shots_on_goal", input_watch.SOG_LINES)}
COLUMNS = ["game_id", "player_id", "prop", "line", "slate_date", "team_id", "model_p_over", "model_version",
           "market_p_over", "market_books", "best_over_decimal", "best_over_book", "best_under_decimal",
           "best_under_book", "predicted_at", "odds_observed_at", "run_id", "watch_note"]


def schedule_starts(run_dir: Path) -> dict[int, str]:
    starts: dict[int, str] = {}
    for path in sorted(run_dir.glob("*_scoring_input.csv")):
        frame = pd.read_csv(path)
        if {"game_id", "game_start_utc"} <= set(frame):
            for game, start in frame[["game_id", "game_start_utc"]].dropna().drop_duplicates("game_id").itertuples(index=False):
                starts[int(game)] = str(start).replace(" ", "T")
    return starts


def load_predictions(slate_date: str, run_id: str, *, operational: Path = OPERATIONAL,
                     runs: Path = RUNS) -> dict[str, tuple[pd.DataFrame, str]]:
    """Each lane's production rows (with model_version and team_id) and prediction time."""
    from backend.nhl.points_hgb_promotion import HGB_AUTHORITY, selected_production_authority
    out: dict[str, tuple[pd.DataFrame, str]] = {}
    sog_path = runs / run_id / "sog_predictions_wide_calibrated.csv"
    manifest = (operational / "sog_feature_inputs" / "season=2026" / f"slate_date={slate_date}"
                / f"run_id={run_id}" / "feature_input_manifest.json")
    teams: dict[int, int] = {}
    if sog_path.is_file() and manifest.is_file():
        sog = pd.read_csv(sog_path)
        sog["model_version"] = [candidate_export.production_sog_identity(s, slate_date)[1] for s in sog.poisson_source]
        teams = dict(zip(sog.player_id.astype("int64"), sog.team_id.astype("int64")))
        out["sog"] = (sog, str(json.loads(manifest.read_text())["feature_cutoff_utc"]))
    captures = sorted((operational / "points_hgb_shadow").glob(
        f"season=*/slate_date={slate_date}/run_id={run_id}/phase=*/captured_at=*"))
    if captures and selected_production_authority()["production_authority"] == HGB_AUTHORITY:
        from backend.nhl import points_candidate_shadows
        # production Points: the production arm's scores when the run used it (operator 2026-12-06)
        points, identity = points_candidate_shadows.production_source(captures[-1])
        points["model_version"] = identity
        points["team_id"] = points.player_id.astype("int64").map(teams)
        out["points"] = (points, str(json.loads((captures[-1] / "receipt.json").read_text())["feature_cutoff_utc"]))
    return out


def placeholder_pairs(quotes: pd.DataFrame) -> set[tuple[str, str]]:
    """(candidate_key, book) whose Over and Under implied probabilities sum above HOLD_CAP."""
    q = quotes.assign(imp=pd.to_numeric(quotes.implied_probability, errors="coerce"))
    wide = q.pivot_table(index=["candidate_key", "sportsbook_key"], columns="quote_side", values="imp", aggfunc="first")
    if not {"OVER", "UNDER"} <= set(wide):
        return set()
    return set(wide.index[(wide.OVER + wide.UNDER) > two_sided_lines.HOLD_CAP])


def load_watch(slate_date: str, run_id: str, *, operational: Path = OPERATIONAL) -> dict[str, Any]:
    path = operational / "input_watch" / f"slate_date={slate_date}" / f"run_id={run_id}" / "input_watch.json"
    return json.loads(path.read_text()) if path.is_file() else {}


def watch_notes(rows: pd.DataFrame, watch: dict[str, Any]) -> list[str | None]:
    """The watch's reason to be careful with each row's model side; the strongest one only.

    LISTED_OUT / MAY_NOT_PLAY: tonight's lineup sources list the player out, or scratched / day to day
    (``input_watch.lineup_out``); these come first and apply to every row of the player.

    SKIP_ROLE_CHANGE: a Points 0.5 play the watch says to skip (``removal_candidates``, rule W included).
    UNEXPLAINED_GAP: the player has a "no input stands out" gap in this lane on the same side.
    ROLE_*: the watch lists a role change; ``role_read`` with this row's model and market says whether the
    model looks behind it, ahead of it, or the change is mixed (none when they agree within 5 points).
    """
    skips = {(p["game_id"], p["player_id"], p["side"]) for p in input_watch.removal_candidates([watch])}
    lanes = (watch.get("disagreements") or {}).get("lanes") or {}
    unexplained = {(LANES[lane][0], int(p["player_id"]), p["side"]) for lane, picks in lanes.items() if lane in LANES
                   for p in picks if str((p.get("reasons") or [""])[0]).startswith("no input stands out")}
    section = watch.get("role_changes") or {}
    lineup = {int(p["player_id"]): p["status"] for p in (watch.get("news") or {}).get("lineup_out") or []}
    direction = {int(p["player_id"]): p["direction"]
                 for p in (section.get("players") or []) + (section.get("rookie_players") or [])}
    out: list[str | None] = []
    for r in rows.itertuples(index=False):
        side = "OVER" if r.model_p_over >= r.market_p_over else "UNDER"
        read = (input_watch.role_read(direction[r.player_id], r.model_p_over, r.market_p_over)
                if r.player_id in direction else "")
        if lineup.get(r.player_id) == "OUT":
            out.append("LISTED_OUT")
        elif lineup.get(r.player_id) == "DOUBTFUL":
            out.append("MAY_NOT_PLAY")
        elif r.prop == "player_points" and r.line == 0.5 and (r.game_id, r.player_id, side) in skips:
            out.append("SKIP_ROLE_CHANGE")
        elif (r.prop, r.player_id, side) in unexplained:
            out.append("UNEXPLAINED_GAP")
        elif read.startswith("model likely behind"):
            out.append("ROLE_MODEL_BEHIND")
        elif read.startswith("model further along"):
            out.append("ROLE_MODEL_AHEAD")
        elif "mixed role change" in read:
            out.append("ROLE_MIXED")
        else:
            out.append(None)
    return out


def build_rows(slate_date: str, run_id: str, *, as_of: str, predictions: dict[str, tuple[pd.DataFrame, str]],
               starts: dict[int, str], watch: dict[str, Any] | None = None,
               operational: Path = OPERATIONAL) -> pd.DataFrame:
    now = candidate_export.parse_utc(as_of)
    if now is None:
        raise ValueError("SITE_LINES_AS_OF_INVALID")
    open_games = {g: s for g, s in starts.items()
                  if (candidate_export.parse_utc(s) or now) > now}
    candidates: list[dict[str, Any]] = []
    versions: dict[tuple[str, int, int], tuple[str, Any, str]] = {}
    for lane, (frame, predicted_at) in predictions.items():
        market_key, lines = LANES[lane]
        frame = frame[frame.game_id.astype("int64").isin(open_games)]
        candidates += input_watch._candidates(frame, market_key=market_key, lines=lines, slate_date=slate_date,
                                              starts=open_games, now_utc=as_of, run_id=run_id)
        for r in frame.itertuples(index=False):
            versions[(market_key, int(r.game_id), int(r.player_id))] = (
                str(r.model_version), None if pd.isna(r.team_id) else int(r.team_id), predicted_at)
    if not candidates:
        return pd.DataFrame(columns=COLUMNS)
    raw, _ = candidate_export.load_retained_quotes(operational, candidates, price_both_sides=True)
    quotes = candidate_export.deduplicate_quotes(raw)
    market = input_watch._market(quotes)
    cand = pd.DataFrame(candidates).merge(market, on="candidate_key", how="inner")
    if cand.empty:
        return pd.DataFrame(columns=COLUMNS)
    q = pd.DataFrame(quotes)
    q["observed"] = pd.to_datetime(q.observation_timestamp_utc, utc=True)
    newest = q.groupby("game_id")["observed"].transform("max")
    bad = placeholder_pairs(q)
    real = np.array([(k, b) not in bad for k, b in zip(q.candidate_key, q.sportsbook_key)])
    usable = q[q["observed"].eq(newest).to_numpy() & real]
    best = best_prices(usable.to_dict("records"))
    best = best[best.price_scope.eq("all_books")]
    price = {(r.lane, int(r.game_id), int(r.player_id), float(r.line), r.quote_side): (float(r.decimal_price), r.sportsbook_key)
             for r in best.itertuples(index=False)}
    lane_of = {market_key: lane for lane, (market_key, _) in LANES.items()}
    seen = newest.groupby(q.game_id).first().to_dict()
    rows = []
    for r in cand.itertuples(index=False):
        game, player, line = int(r.game_id), int(r.player_id), float(r.market_line)
        version, team, predicted_at = versions[(r.market_key, game, player)]
        p_over = float(r.market_p) if r.selected_side == "OVER" else 1 - float(r.market_p)
        over = price.get((lane_of[r.market_key], game, player, line, "OVER"), (None, None))
        under = price.get((lane_of[r.market_key], game, player, line, "UNDER"), (None, None))
        rows.append((game, player, r.market_key, line, slate_date, team, float(r.probability_over), version, p_over,
                     int(r.books), over[0], over[1], under[0], under[1], predicted_at, seen[r.game_id].isoformat(), run_id))
    out = pd.DataFrame(rows, columns=COLUMNS[:-1])
    out["watch_note"] = pd.Series(watch_notes(out, watch or {}), index=out.index, dtype="object")
    if out.duplicated(["game_id", "player_id", "prop", "line"]).any():
        raise ValueError("SITE_LINES_DUPLICATE_KEY")
    return out.sort_values(["prop", "game_id", "player_id", "line"]).reset_index(drop=True)


def publish(connection, rows: pd.DataFrame) -> dict[str, Any]:
    """Replace each game's rows for the props published; a started game is left as it was."""
    import psycopg
    result: dict[str, Any] = {"rows_written": 0, "games_written": 0, "games_refused": []}
    insert = (f"INSERT INTO nhl.site_market_lines ({', '.join(COLUMNS)}) "
              f"VALUES ({', '.join(['%s'] * len(COLUMNS))})")
    for game, part in rows.groupby("game_id"):
        try:
            with connection.transaction(), connection.cursor() as cur:
                cur.execute("DELETE FROM nhl.site_market_lines WHERE game_id = %s AND prop = ANY(%s)",
                            (int(game), sorted(part.prop.unique())))
                cur.executemany(insert, [tuple(None if pd.isna(v) else (v.item() if isinstance(v, np.generic) else v)
                                               for v in row) for row in part[COLUMNS].itertuples(index=False)])
        except psycopg.errors.InsufficientPrivilege:
            result["games_refused"].append(int(game))
            continue
        result["rows_written"] += len(part)
        result["games_written"] += 1
    return result


def summarize(rows: pd.DataFrame) -> dict[str, Any]:
    gap = (rows.model_p_over - rows.market_p_over).abs()
    return {"rows": int(len(rows)), "games": int(rows.game_id.nunique()),
            "by_prop_line": {f"{p} {l:g}": int(n) for (p, l), n in rows.groupby(["prop", "line"]).size().items()},
            "watch_notes": {k: int(v) for k, v in rows.watch_note.value_counts().items()},
            "largest_gap": None if rows.empty else round(float(gap.max()), 4),
            "both_prices": int((rows.best_over_decimal.notna() & rows.best_under_decimal.notna()).sum())}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--slate-date", required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--as-of", help="replay time (dry run only); default now")
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--out", type=Path, help="also save the rows as CSV")
    args = ap.parse_args()
    if args.write and args.as_of:
        ap.error("--as-of is for dry runs")
    as_of = args.as_of or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    rows = build_rows(args.slate_date, args.run_id, as_of=as_of,
                      predictions=load_predictions(args.slate_date, args.run_id),
                      starts=schedule_starts(RUNS / args.run_id), watch=load_watch(args.slate_date, args.run_id))
    report = {"mode": "WRITE" if args.write else "DRY_RUN", "as_of": as_of, **summarize(rows)}
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        rows.to_csv(args.out, index=False)
    if args.write and len(rows):
        import psycopg
        from dotenv import load_dotenv
        from backend.nhl.database_access import database_url
        if "NHL_OPERATIONS_DATABASE_URL" not in os.environ:   # the daily run passes only this login
            load_dotenv(ROOT / "backend/.env", override=False)
        with psycopg.connect(database_url("operations"), prepare_threshold=None, connect_timeout=15) as connection:
            connection.execute("SET LOCAL statement_timeout = '30s'")
            report.update(publish(connection, rows))
    print("NHL_SITE_MARKET_LINES=" + json.dumps(report, sort_keys=True))
    if args.write:
        print("NHL_CHILD_SUMMARY_JSON=" + json.dumps({
            "database_row_counts": {"site_market_lines": int(report.get("rows_written", 0))},
            "database_row_counts_complete": True, "transaction_disposition": "COMMITTED"}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
