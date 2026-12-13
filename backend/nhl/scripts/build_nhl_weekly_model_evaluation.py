#!/usr/bin/env python3
"""Weekly NHL model evaluation: where every model and shadow stands.

Reuses the governed grades only:
- each slate's latest performance summary for the W/L of every model and
  shadow (Moneyline, Puck Line, SOG arms, Points HGB and Phoenix, Saves);
- `freeze_nhl_sog_points_wl_baseline.sog_rows` / `points_rows` for row-level
  production SOG and Points HGB grades, which already check their totals
  against the governed result;
- `backend.nhl.two_sided_lines` to mark which of those rows had a two-sided
  line (same book quoted Over and Under before the prediction), from 2026-10-10.

Adds probability quality (Brier, log loss), calibration by probability band
and the segments whose results differ most from their predicted confidence.
Read-only for grades. Writes `docs/nhl/weekly_model_evaluation_<as_of>.md`,
updates the improvement log (`docs/nhl/model_improvement_log.json` and its
markdown view) from the flagged segments, and writes data under
`artifacts/analysis/nhl/model_evaluation/weekly_<as_of>/`; per-slate rows are
cached by summary identity so later weeks do not regrade the season.
"""
from __future__ import annotations

import argparse
import json
import tempfile
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

from backend.nhl import two_sided_lines
from backend.nhl.scripts import freeze_nhl_sog_points_wl_baseline as baseline

ROOT = Path(__file__).resolve().parents[3]
OUT_ROOT = ROOT / "artifacts/analysis/nhl/model_evaluation"
CACHE = OUT_ROOT / "row_cache"
DOCS = ROOT / "docs/nhl"
SOG_START, POINTS_START = "2026-10-08", "2026-10-10"
# SOG production became HGB on 2026-10-25; the Poisson formula has run as a
# shadow since. The formula lane is production rows before and shadow rows after.
FORMULA_SHADOW_START = "2026-10-25"
FORMULA_LANE = "sog formula"
# First slate with timestamped production SOG and Points HGB candidates for quote matching.
TWO_SIDED_START = "2026-10-10"
OPERATIONAL = ROOT / "artifacts/operational/nhl"
MIN_SEGMENT = 40
FLAG_GAP = 0.05          # flag a segment when results differ from confidence by 5+ points
CLEAR_WEEKS = 3          # weeks in a row unflagged before suggesting an entry is resolved
LOG_JSON = DOCS / "model_improvement_log.json"
LOG_MD = DOCS / "model_improvement_log.md"
MANUAL_STATUSES = {"TESTING", "PROMOTED", "REJECTED", "WATCH", "RESOLVED", "RETIRED_MODEL"}
# Production rows before the current model of their lane (Points models before
# the current identity) appear only in the gap table, under this lane.
RETIRED_POINTS_LANE = "points retired models"
# Improvement-log keys carry the model they were measured on (2026-11-15);
# entries from before that pooled retired models and are RETIRED_MODEL.
from backend.nhl.sog_hgb_count_model import MODEL_IDENTITY as SOG_V2_IDENTITY, production_model_identity as sog_model_key  # noqa: E402


def _days(start: str, end: str) -> list[str]:
    d0, d1 = date.fromisoformat(start), date.fromisoformat(end)
    return [(d0 + timedelta(days=i)).isoformat() for i in range((d1 - d0).days + 1)]


def _summary(day: str) -> dict | None:
    try:
        return baseline._latest_summary(day)[1]
    except FileNotFoundError:
        return None


def _read_cache(path: Path) -> pd.DataFrame:
    """A cached slate; a slate with no rows is cached as an empty file (2026-11-29)."""
    try:
        return pd.read_csv(path)
    except pd.errors.EmptyDataError:
        return pd.DataFrame()


def formula_shadow_rows(day: str, summary: dict) -> pd.DataFrame:
    """Latest-pregame SOG formula shadow rows graded like production rows."""
    from backend.nhl.sog_formula_shadow import MODEL_IDENTITY
    from backend.nhl.sog_shrunk_rate_shadow import latest_pregame_rows
    path = CACHE / "sog_formula" / f"{day}_{summary['summary_identity'][:16]}.csv"
    if path.is_file():
        return _read_cache(path)
    rows = latest_pregame_rows(
        slate_date=day, reconciliation_package=baseline._package(day, summary["reconciliation_package"]),
        capture_root=OPERATIONAL / "sog_formula_shadows", model_identity=MODEL_IDENTITY)
    if not rows.empty:
        count = pd.to_numeric(rows.official_sog, errors="coerce")
        line = pd.to_numeric(rows.line, errors="coerce")
        side = np.where(pd.to_numeric(rows.shadow_p_over) >= 0.5, "OVER", "UNDER")
        rows = pd.DataFrame({"slate_date": day, "game_id": rows.game_id, "player_id": rows.player_id,
                             "line": line, "p_over": pd.to_numeric(rows.shadow_p_over), "selected_side": side,
                             "grading_state": np.where((side == "OVER") == (count > line), "WIN", "LOSS")})
    path.parent.mkdir(parents=True, exist_ok=True)
    rows.to_csv(path, index=False)
    return rows


def _cached_rows(lane: str, day: str, identity: str) -> pd.DataFrame:
    """Governed rows for one slate, cached by the summary identity they came from."""
    path = CACHE / lane / f"{day}_{identity[:16]}.csv"
    if path.is_file():
        return _read_cache(path)
    rows, _ = (baseline.sog_rows if lane == "sog" else baseline.points_rows)(day)
    path.parent.mkdir(parents=True, exist_ok=True)
    rows.to_csv(path, index=False)
    return rows


def _cached_two_sided_keys(day: str, load_candidates) -> dict[str, list | None]:
    """Two-sided keys with the market's no-vig P(over) for one slate.

    Entries are [game_id, player_id, line, market_p_over or null]; cached by
    the slate's retained odds snapshot count (v2 adds the market probability;
    v3 binds same-name players by market_name_identity, not last-row-wins).
    """
    snapshots = len(list((OPERATIONAL / "odds_observations" / "season=2026" / f"slate_date={day}").glob("observation=*")))
    path = CACHE / "two_sided" / f"{day}_{snapshots}_v3.json"
    if path.is_file():
        return json.loads(path.read_text())
    evidence = two_sided_lines.load_evidence(OPERATIONAL, day, candidates=load_candidates())
    keys = {}
    for lane, found in evidence["keys"].items():
        market = (evidence.get("market_p_over") or {}).get(lane) or {}
        keys[lane] = (sorted([int(g), int(p), float(line), market.get((g, p, line))] for g, p, line in found)
                      if found is not None else None)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(keys) + "\n")
    return keys


def _cached_market_books(day: str, load_candidates) -> dict[str, list | None]:
    """[game_id, player_id, line, books] per lane: how many books priced both sides of each line before the prediction.
    Cached apart from the two-sided keys, whose 4-field entries other scripts unpack."""
    snapshots = len(list((OPERATIONAL / "odds_observations" / "season=2026" / f"slate_date={day}").glob("observation=*")))
    path = CACHE / "market_books" / f"{day}_{snapshots}_v1.json"
    if path.is_file():
        return json.loads(path.read_text())
    evidence = two_sided_lines.load_evidence(OPERATIONAL, day, candidates=load_candidates())
    books = {lane: (sorted([int(g), int(p), float(line), int(n)] for (g, p, line), n in found.items())
                    if found is not None else None)
             for lane, found in (evidence.get("market_books") or {}).items()}
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(books) + "\n")
    return books


def market_books(rows: pd.DataFrame, entries: list | None) -> pd.Series:
    """Books pricing both sides of each row's line (0 when none)."""
    found = {(int(e[0]), int(e[1]), float(e[2])): int(e[3]) for e in (entries or [])}
    return pd.Series([found.get((int(g), int(p), float(line)), 0) for g, p, line in
                      zip(rows.game_id, rows.player_id, rows.line)], index=rows.index, dtype=int)


def mark_two_sided(rows: pd.DataFrame, keys: list | None) -> pd.Series:
    """True/False per row; NA when the slate has no quote evidence for the lane."""
    if keys is None:
        return pd.Series(pd.NA, index=rows.index, dtype="boolean")
    found = {(int(entry[0]), int(entry[1]), float(entry[2])) for entry in keys}
    return pd.Series([(int(g), int(p), float(line)) in found for g, p, line in
                      zip(rows.game_id, rows.player_id, rows.line)], index=rows.index, dtype="boolean")


def market_p_over(rows: pd.DataFrame, keys: list | None) -> pd.Series:
    """The market's no-vig P(over) per row on a two-sided line, else NaN."""
    found = {(int(e[0]), int(e[1]), float(e[2])): e[3] for e in (keys or []) if len(e) > 3 and e[3] is not None}
    return pd.Series([found.get((int(g), int(p), float(line)), np.nan) for g, p, line in
                      zip(rows.game_id, rows.player_id, rows.line)], index=rows.index, dtype=float)


GAP_BANDS = (("model 10+ below", -1.0, -0.10), ("within 10", -0.10, 0.10),
             ("10-15 above", 0.10, 0.15), ("over 15 above", 0.15, 1.0))


def gap_band(gap: pd.Series) -> pd.Series:
    """Model minus market on the selected side, in the bands the operator reviews."""
    band = pd.Series(pd.NA, index=gap.index, dtype="object")
    for label, low, high in GAP_BANDS:
        inside = gap.gt(low) & gap.le(high) if low > -1 else gap.le(high)
        band[inside] = label
    return band


def gap_table(rows: pd.DataFrame, week: list[str]) -> pd.DataFrame:
    """W-L and log loss (model vs market) by lane, gap band and side."""
    if "gap_band" not in rows:
        return pd.DataFrame()
    priced = rows[rows.gap_band.notna()]
    out = []
    for (lane, band, side), g in priced.groupby(["lane", "gap_band", "selected_side"]):
        w = g[g.slate_date.isin(week)]
        y = g.y_over.to_numpy(float)
        ll = lambda p: float(-np.mean(y * np.log(np.clip(p, 1e-6, 1 - 1e-6))  # noqa: E731
                                     + (1 - y) * np.log(np.clip(1 - p, 1e-6, 1 - 1e-6))))
        out.append({"lane": lane, "gap_band": band, "side": side, "n": int(len(g)),
                    "week_wins": int(w.win.sum()), "week_losses": int(len(w) - w.win.sum()),
                    "wins": int(g.win.sum()), "losses": int(len(g) - g.win.sum()),
                    "win_rate": float(g.win.mean()), "model_p": float(g.p_pick.mean()),
                    "market_p": float(g.market_p_pick.mean()),
                    "log_loss_model": ll(g.p_over.to_numpy(float)), "log_loss_market": ll(g.market_p_over.to_numpy(float))})
    order = {label: i for i, (label, _, _) in enumerate(GAP_BANDS)}
    frame = pd.DataFrame(out)
    return frame.sort_values(["lane", "gap_band", "side"], key=lambda s: s.map(order) if s.name == "gap_band" else s) \
        if len(frame) else frame


# The operator's 8rain searches as saved in the station (NHL Backlog P2.55; register "setting" items). Each row:
# (name, lane, line, side, measure, low, high, fair low, fair high). measure "ev" = model probability x price - 1,
# "edge" = model probability minus the price's implied probability; both after fees, as the station filters
# ("EV, Edge, and their filters include fees"). Fair low/high = the Fair Odds filter as model probability (None = blank).
# Updated 2026-12-07 (operator): Points 0.5 Over EV 0-30; Points 0.5 Under fair -122..-100 EV 0-10; Points 1.5 Over
# EV 10-30 (all 2026-12-06); SOG 1.5 Over fair -500..-133 Edge 6-10; SOG 1.5 Under EV 10+ after fees, fair blank.
SEARCHES = (("Points Over 0.5", "points", 0.5, "OVER", "ev", 0.0, 0.30, None, None),
            ("Points Under 0.5", "points", 0.5, "UNDER", "ev", 0.0, 0.10, 0.5, 0.5495),
            ("Points Over 1.5", "points", 1.5, "OVER", "ev", 0.10, 0.30, None, None),
            ("SOG Over 1.5", "sog", 1.5, "OVER", "edge", 0.06, 0.10, 0.5714, 0.8333),
            ("SOG Under 1.5", "sog", 1.5, "UNDER", "ev", 0.10, np.inf, None, None))
# Novig's pregame taker fee from 2026-12-01: 0.03 x P x (1 - P) per contract, i.e. 3% x (1 - P) of the stake (the station's
# Record Play: $0.13 on $10 at 55.6%). Applied to every best price, as if taken at Novig: the four books' best price can be a
# no-fee book (BetOnline, Pinnacle), so plays near a threshold are slightly undercounted there.
TAKER_FEE = 0.03


def after_fee(decimal_price: pd.Series) -> pd.Series:
    """Decimal price net of the taker fee (the fee is paid on top of the stake)."""
    return decimal_price / (1 + TAKER_FEE * (1 - 1 / decimal_price))


def _side_rows(rows: pd.DataFrame) -> pd.DataFrame:
    """Rows with ``p_side`` and ``market_p_side``: both sides when given (``both_sides``), else the model's pick only."""
    if "p_side" in rows and "market_p_side" in rows:
        return rows
    return rows.assign(p_side=rows.p_pick, market_p_side=rows.market_p_pick)


def _qualifies(r: pd.DataFrame, lane, line, side, measure, lo, hi, plo, phi) -> pd.Series:
    net = after_fee(r.decimal_price)
    value = r.p_side * net - 1 if measure == "ev" else r.p_side - 1 / net
    keep = r.lane.eq(lane) & r.line.astype(float).eq(line) & r.selected_side.eq(side) & value.between(lo, hi)
    return keep & r.p_side.between(plo, phi) if plo is not None else keep


def search_table(rows: pd.DataFrame, week: list[str]) -> pd.DataFrame:
    """The operator's searches on priced two-sided rows (both sides when given): wins vs model, market fair and price.
    Price and ROI are after the taker fee."""
    if "decimal_price" not in rows or not ({"market_p_pick", "market_p_side"} & set(rows.columns)):
        return pd.DataFrame()
    r = _side_rows(rows)
    priced = r[r.decimal_price.gt(1) & r.market_p_side.notna()].copy()
    priced["net"] = after_fee(priced.decimal_price)
    priced["implied"] = 1 / priced.net
    priced["profit"] = np.where(priced.win.eq(1), priced.net - 1, -1.0)
    out = []
    for name, lane, line, side, measure, lo, hi, plo, phi in SEARCHES:
        g = priced[_qualifies(priced, lane, line, side, measure, lo, hi, plo, phi)]
        if g.empty:
            continue
        w = g[g.slate_date.isin(week)]
        slates = priced[priced.lane.eq(lane)].slate_date.nunique()
        out.append({"search": name, "plays": int(len(g)), "per_slate": len(g) / slates if slates else np.nan,
                    "week_wins": int(w.win.sum()), "week_losses": int(len(w) - w.win.sum()),
                    "wins": int(g.win.sum()), "losses": int(len(g) - g.win.sum()), "win_rate": float(g.win.mean()),
                    "model_p": float(g.p_side.mean()), "market_p": float(g.market_p_side.mean()),
                    "price_p": float(g.implied.mean()), "roi": float(g.profit.mean()),
                    "price_beats_market": float((g.market_p_side * g.net > 1).mean())})
    return pd.DataFrame(out)


def week_search_table(rows: pd.DataFrame, week: list[str]) -> pd.DataFrame:
    """The searches on this week's plays only, at the best price at every book, then at the operator's four
    (operator 2026-12-06: the weekly review shows the whole week at all books and at the four books)."""
    w = rows[rows.slate_date.astype(str).isin(week)]
    out = []
    for scope, col in (("All books", "decimal_price_all"), ("Your four books", "decimal_price")):
        if col not in w:
            continue
        t = search_table(w.assign(decimal_price=w[col]), week)
        if len(t):
            out.append(t.assign(books=scope))
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


# Week from zero (operator 2026-12-06): every priced prediction, both sides, by 10-point EV band, all books and the
# four; then the current practice (searches, placed wagers) in the same bands. EV = model probability x decimal price - 1.
EV_EDGES = [-np.inf, -0.40, -0.30, -0.20, -0.10, 0.0, 0.10, 0.20, 0.30, 0.40, 0.50, 0.60, np.inf]
EV_LABELS = ["<-40", "-40..-30", "-30..-20", "-20..-10", "-10..0", "0..10", "10..20", "20..30", "30..40", "40..50",
             "50..60", "60+"]
DAILY_WAGERS = ROOT / "artifacts/analysis/nhl/8rain_bets/daily"


def both_sides(rows: pd.DataFrame) -> pd.DataFrame:
    """Each prediction on both sides: the pick as graded, and the other side with 1 - p and the result flipped."""
    other = rows.assign(selected_side=np.where(rows.selected_side.eq("OVER"), "UNDER", "OVER"), win=1 - rows.win)
    out = pd.concat([rows.assign(model_pick=True), other.assign(model_pick=False)], ignore_index=True)
    out["p_side"] = np.where(out.selected_side.eq("OVER"), out.p_over, 1 - out.p_over)
    if "market_p_over" in out:
        out["market_p_side"] = np.where(out.selected_side.eq("OVER"), out.market_p_over, 1 - out.market_p_over)
    return out


def ev_grid(rows: pd.DataFrame, price_col: str) -> pd.DataFrame:
    """ROI and plays by lane, line, side and EV band at the price in ``price_col`` (unpriced rows dropped)."""
    r = rows[rows[price_col].gt(1)].copy()
    if r.empty:
        return pd.DataFrame()
    r["ev"] = (r.p_side * r[price_col] - 1).round(6)   # 0.6 x 2.0 - 1 lands in the 20..30 band, not 10..20
    r["profit"] = np.where(r.win.eq(1), r[price_col] - 1, -1.0)
    r["ev_band"] = pd.cut(r.ev, EV_EDGES, labels=EV_LABELS, right=False)
    g = r.groupby(["lane", "line", "selected_side", "ev_band"], observed=True).profit.agg(["mean", "size"]).reset_index()
    return g.rename(columns={"mean": "roi", "size": "plays", "selected_side": "side"})


def placed_wagers(week: list[str], root: Path = DAILY_WAGERS) -> pd.DataFrame:
    """The operator's placed SOG and Points wagers for the week from the saved station dailies (latest export of each
    wager), in the grid's shape: EV at the price taken with the station's No-Vig (our model's fair) as the probability."""
    # Range exports (8rainstation_<from>_to_<to>.csv, no fee columns) sort before the dailies, so a daily wins.
    files = sorted(root.glob("8rainstation_*.csv")) if root.is_dir() else []
    if not files:
        return pd.DataFrame()
    d = pd.concat([pd.read_csv(f) for f in files], ignore_index=True)
    d = d[d.League.eq("NHL")].drop_duplicates("Wager ID", keep="last")
    d = d[pd.to_datetime(d["Event Date"]).dt.date.astype(str).isin(week) & d.Grade.isin(["W", "L"])]
    bet = d.Bet.astype(str)
    d = d.assign(lane=np.select([bet.str.contains("Shots On Goal"), bet.str.contains("Points")], ["sog", "points"], ""),
                 selected_side=bet.str.split().str[0].str.upper(), line=pd.to_numeric(bet.str.split().str[-1], errors="coerce"))
    d = d[d.lane.ne("") & d.selected_side.isin(["OVER", "UNDER"])]
    dec = lambda a: np.where(a < 0, 1 + 100 / -a, 1 + a / 100)
    return pd.DataFrame({"lane": d.lane, "line": d.line, "selected_side": d.selected_side, "slate_date": week[0],
                         "p_side": 1 / dec(d["No-Vig"].astype(float)), "decimal_price": dec(d.Odds.astype(float)),
                         "win": d.Grade.eq("W").astype(int), "amount": d.Amount.astype(float),
                         "net": (d["Net P/L"] if "Net P/L" in d else pd.Series(np.nan, index=d.index)).astype(float)
                         .fillna(d["$ W/L"].astype(float) if "$ W/L" in d else np.nan)}).reset_index(drop=True)


def search_rows(rows: pd.DataFrame) -> pd.DataFrame:
    """The rows each search would play at the four books' price (same rule as ``search_table``), tagged by search."""
    r = _side_rows(rows) if "p_side" not in rows else rows
    r = r[r.decimal_price.gt(1)]
    out = [r[_qualifies(r, lane, line, side, measure, lo, hi, plo, phi)]
           for _, lane, line, side, measure, lo, hi, plo, phi in SEARCHES]
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


def grid_lines(grids: list[tuple[str, pd.DataFrame]]) -> list[str]:
    """Markdown rows: one per source x lane x line x side, a cell per EV band as ROI (plays)."""
    lines = ["| Source | Lane | Line | Side | " + " | ".join(EV_LABELS) + " | All |",
             "|---|---|---:|---|" + "---:|" * (len(EV_LABELS) + 1)]
    for source, g in grids:
        if g.empty:
            continue
        for (lane, line, side), k in g.groupby(["lane", "line", "side"], sort=True):
            cells = {str(b): f"{100 * x:+.0f}% ({n})" for b, x, n in zip(k.ev_band, k.roi, k.plays)}
            n = int(k.plays.sum())
            total = f"{100 * (k.roi * k.plays).sum() / n:+.1f}% ({n})"
            lines.append(f"| {source} | {lane} | {line} | {side} | " + " | ".join(cells.get(b, "") for b in EV_LABELS)
                         + f" | {total} |")
    return lines


# Week by week (operator 2026-12-06 "build the grid"): the same EV bands for every week the current models have, so a
# band's direction shows week to week instead of one season average. SOG V2 before its first published slate
# (2026-11-15) comes from the V2 rescore of 2026-10-25..11-14 (the same fit as the frozen V2, P2.51), labelled.
SOG_V2_RESCORE = ROOT / "artifacts/analysis/nhl/sog_hgb_count_model/pp_corrected_refit_2026-11-15/live_rows.csv"
SOG_LINES = (1.5, 2.5, 3.5)
WEEKS_DOC = DOCS / "ev_band_weeks.md"   # last week / current week / past four weeks, market lines


def week_ending(day: str, as_of: str) -> str:
    """The Saturday-ending report week (ending ``as_of``) a slate falls in."""
    back = (date.fromisoformat(as_of) - date.fromisoformat(day)).days // 7
    return (date.fromisoformat(as_of) - timedelta(days=7 * back)).isoformat()


def week_label(end: str) -> str:
    """A report week as Sunday-Saturday, e.g. "11-29 to 12-05" (slates Sunday through Saturday, the large Saturday slate last; reviewed on Sunday, operator 2026-12-06)."""
    return f"{(date.fromisoformat(end) - timedelta(days=6)).isoformat()[5:]} to {end[5:]}"


def sog_v2_rescored(before: str, path: Path = SOG_V2_RESCORE) -> pd.DataFrame:
    """SOG V2's rescored predictions before ``before``, both sides of 1.5, 2.5 and 3.5 (Poisson ladder on V2's mean)."""
    from scipy.stats import poisson
    if not path.is_file():
        return pd.DataFrame()
    r = pd.read_csv(path)
    r = r[r.game_date.astype(str).lt(before) & r.shots_on_goal.notna()]
    out = []
    for line in SOG_LINES:
        p_over = poisson.sf(int(line), r.V2.clip(lower=1e-6).to_numpy())
        over = (r.shots_on_goal > line).astype(int).to_numpy()
        base = dict(lane="sog", slate_date=r.game_date.astype(str).to_numpy(), game_id=r.game_id.to_numpy(),
                    player_id=r.player_id.to_numpy(), line=line, p_over=p_over, rescored=True)
        out += [pd.DataFrame({**base, "selected_side": "OVER", "win": over, "p_side": p_over}),
                pd.DataFrame({**base, "selected_side": "UNDER", "win": 1 - over, "p_side": 1 - p_over})]
    return pd.concat(out, ignore_index=True)


def sog_matchup_history(before: str) -> pd.DataFrame:
    """MATCHUP_SOG's shadow predictions from 2026-11-16 to ``before`` (production from 2026-12-13), both sides of every
    line, so the current model's weeks do not start empty. Rows the retired formula priced are left out, as in production."""
    from scipy.stats import poisson
    from backend.nhl import sog_candidate_shadows as shadow, sog_matchup_shadow as matchup
    from backend.nhl.scripts import grade_nhl_sog_candidate_shadows as grader
    out = []
    for day in _days(matchup.FIRST_SLATE, (date.fromisoformat(before) - timedelta(days=1)).isoformat()):
        r = grader.slate_rows(day)
        if r.empty:
            continue
        source = pd.read_csv(shadow.RUNS_ROOT / r.run_id.iloc[0] / "sog_hgb_features.csv",
                             usecols=["game_id", "player_id", "poisson_source"])
        r = r.merge(source[source.poisson_source.eq("hgb_count")], on=["game_id", "player_id"])
        r = r[r[matchup.ARM].notna()]
        for line in SOG_LINES:
            p_over = poisson.sf(int(line), r[matchup.ARM].to_numpy())
            over = (r.official_sog > line).astype(int).to_numpy()
            base = dict(lane="sog", slate_date=day, game_id=r.game_id.to_numpy(), player_id=r.player_id.to_numpy(),
                        line=line, p_over=p_over, rescored=True)
            out += [pd.DataFrame({**base, "selected_side": "OVER", "win": over, "p_side": p_over}),
                    pd.DataFrame({**base, "selected_side": "UNDER", "win": 1 - over, "p_side": 1 - p_over})]
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


def sog_earlier_rows(before: str) -> pd.DataFrame:
    """The current SOG model's predictions before its first production slate."""
    return sog_v2_rescored(before) if sog_model_key() == SOG_V2_IDENTITY else sog_matchup_history(before)


# Saves (operator 2026-12-06 "set up similar weekly review charts for points and saves"): the current production
# Saves model (shots x save rate, from the 2026-11-02 slate) on both sides of every ladder line, priced like SOG and
# Points (each book's latest quote before the prediction). Goalie lines differ by goalie, so the views pool them
# (line 0 in the grid = all lines); unsettled predictions (goalie did not start) are void.
SAVES_START = "2026-11-02"
SAVES_ALL_LINES = 0.0


def saves_ev_rows(day: str, load_candidates) -> pd.DataFrame:
    """Both sides of the day's settled production Saves predictions with the best price before the prediction at
    the four books and at all books, and how many books priced both sides of the line."""
    from backend.nhl.scripts.report_nhl_sog_points_price_view import MY_BOOKS
    snapshots = len(list((OPERATIONAL / "odds_observations" / "season=2026" / f"slate_date={day}").glob("observation=*")))
    path = CACHE / "saves_ev" / f"{day}_{snapshots}_v2.csv"   # v2 adds the best-price books
    if path.is_file():
        return pd.read_csv(path)
    ce = two_sided_lines.candidate_export
    rows = [r for r in load_candidates() if r["slate_date"] == day and r["market_key"] == "goalie_saves"
            and r["model_role"] == "PRODUCTION"]
    rows, _ = ce.scope_regular_season_pregame(rows)
    rows = ce.deduplicate_candidates(rows)
    quotes, _ = ce.load_retained_quotes(OPERATIONAL, rows, price_both_sides=True) if rows else ([], None)
    preds = pd.DataFrame([dict(game_id=int(float(r["game_id"])), player_id=int(float(r["goalie_id"])),
                               line=float(r["market_line"]), p_over=float(r["probability_over"]),
                               outcome=r["outcome_side"]) for r in rows if r.get("outcome_status") == "SETTLED"])
    cols = ["lane", "slate_date", "game_id", "player_id", "line", "selected_side", "p_side", "win", "decimal_price",
            "decimal_price_all", "market_books", "book", "book_all"]
    if preds.empty:
        out = pd.DataFrame(columns=cols)
    else:
        q = pd.DataFrame(ce.deduplicate_quotes(quotes)) if quotes else pd.DataFrame(
            columns=["game_id", "goalie_id", "market_line", "quote_side", "sportsbook_key", "decimal_price", "implied_probability"])
        q = q.assign(game_id=pd.to_numeric(q.game_id, errors="coerce"), player_id=pd.to_numeric(q.goalie_id, errors="coerce"),
                     line=pd.to_numeric(q.market_line, errors="coerce"),
                     decimal_price=pd.to_numeric(q.decimal_price, errors="coerce"),
                     implied=pd.to_numeric(q.implied_probability, errors="coerce")).dropna(subset=["game_id", "player_id", "line"])
        key = ["game_id", "player_id", "line"]
        pair = q.pivot_table(index=key + ["sportsbook_key"], columns="quote_side", values="implied", aggfunc="mean")
        pair = pair.reindex(columns=["OVER", "UNDER"])
        ok = pair.OVER.notna() & pair.UNDER.notna() & (pair.OVER + pair.UNDER).le(two_sided_lines.HOLD_CAP)
        books = pair[ok].reset_index().groupby(key).size().rename("market_books")
        priced = q[q.decimal_price.gt(1)]
        def best(frame):
            top = frame.sort_values(["decimal_price", "sportsbook_key"]).groupby(key + ["quote_side"]).tail(1)
            return top.set_index(key + ["quote_side"])[["decimal_price", "sportsbook_key"]]
        all_best, my_best = best(priced), best(priced[priced.sportsbook_key.isin(MY_BOOKS)])
        parts = []
        for side in ("OVER", "UNDER"):
            r = preds.assign(selected_side=side, p_side=preds.p_over if side == "OVER" else 1 - preds.p_over,
                             win=(preds.outcome == side).astype(int))
            idx = pd.MultiIndex.from_frame(r[key].assign(quote_side=side))
            mine, every = my_best.reindex(idx), all_best.reindex(idx)
            r["decimal_price"], r["book"] = mine.decimal_price.to_numpy(), mine.sportsbook_key.to_numpy()
            r["decimal_price_all"], r["book_all"] = every.decimal_price.to_numpy(), every.sportsbook_key.to_numpy()
            parts.append(r)
        out = pd.concat(parts, ignore_index=True)
        out = out.merge(books.reset_index(), on=key, how="left").fillna({"market_books": 0})
        out = out.assign(lane="saves", slate_date=day)[cols]
    path.parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(path, index=False)
    return out


MARKET_SPLIT = (("Market lines (2+ books price both sides)", 2), ("Thin lines (fewer than 2 books)", 0))


def market_split(books: pd.Series) -> pd.Series:
    """The grid's split (operator 2026-12-06 "Yes, add the split"): lines with a real market, 2+ books pricing both
    sides, apart from lines one book or none prices both ways (mostly alternate lines)."""
    return pd.Series(np.where(books.fillna(0).ge(2), MARKET_SPLIT[0][0], MARKET_SPLIT[1][0]), index=books.index)


def weekly_grid(ev_rows: pd.DataFrame, as_of: str) -> pd.DataFrame:
    """ROI and plays by scope, market split, lane, line, side, EV band and report week."""
    out = []
    for scope, col in (("All books", "decimal_price_all"), ("Your four books", "decimal_price")):
        r = ev_rows[ev_rows[col].gt(1)].copy()
        if r.empty:
            continue
        r["week"] = r.slate_date.astype(str).map(lambda d: week_ending(d, as_of))
        r["ev"] = (r.p_side * r[col] - 1).round(6)
        r["profit"] = np.where(r.win.eq(1), r[col] - 1, -1.0)
        r["ev_band"] = pd.cut(r.ev, EV_EDGES, labels=EV_LABELS, right=False)
        r["split"] = market_split(r["market_books"] if "market_books" in r else pd.Series(0, index=r.index))
        g = r.groupby(["split", "lane", "line", "selected_side", "ev_band", "week"], observed=True).profit.agg(["mean", "size"])
        out.append(g.reset_index().rename(columns={"mean": "roi", "size": "plays", "selected_side": "side"}).assign(books=scope))
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


MONTH_DOC = DOCS / "ev_band_month.md"   # month (past four weeks) / season, every fourth Sunday
MONTH_ANCHOR = "2026-12-05"   # first monthly review week (operator 2026-12-06: every fourth Sunday, not calendar months)


def is_month_week(as_of: str, anchor: str = MONTH_ANCHOR) -> bool:
    """Whether the week ending ``as_of`` closes a review month (every fourth week from the anchor)."""
    return (date.fromisoformat(as_of) - date.fromisoformat(anchor)).days % 28 == 0


BOOK_NAMES = {"betonlineag": "BetOnline", "novig": "Novig", "kalshi": "Kalshi", "pinnacle": "Pinnacle",
              "draftkings": "DraftKings", "fanduel": "FanDuel", "betmgm": "BetMGM", "williamhill_us": "Caesars",
              "espnbet": "ESPN BET", "hardrockbet": "Hard Rock", "ballybet": "Bally Bet", "betrivers": "BetRivers",
              "bovada": "Bovada", "fanatics": "Fanatics", "prophetx": "ProphetX", "courtside": "Courtside",
              "lowvig": "LowVig", "mybookieag": "MyBookie", "betus": "BetUS", "fliff": "Fliff", "bet365": "bet365",
              "polymarket": "Polymarket", "betparx": "betPARX", "rebet": "ReBet", "betopenly": "BetOpenly"}


def book_days(price_books: list[pd.DataFrame], saves: pd.DataFrame) -> pd.DataFrame:
    """lane, day, line, scope, book for every book that supplied a best price (SOG/Points price caches, Saves rows)."""
    scope = {"all_books": "All books", "my_books": "Your four books"}
    parts = [p[["lane", "day", "line", "price_scope", "sportsbook_key"]].rename(columns={"price_scope": "scope", "sportsbook_key": "book"})
             .assign(scope=lambda f: f.scope.map(scope)) for p in price_books if len(p)]
    if len(saves) and "book" in saves:
        s = saves.rename(columns={"slate_date": "day"})
        parts += [s[["lane", "day", "line", "book"]].assign(scope="Your four books"),
                  s[["lane", "day", "line", "book_all"]].rename(columns={"book_all": "book"}).assign(scope="All books")]
    out = pd.concat(parts, ignore_index=True).dropna(subset=["book"]) if parts else pd.DataFrame(
        columns=["lane", "day", "line", "scope", "book"])
    return out.drop_duplicates()


def books_line(books: pd.DataFrame | None, lane: str, days: set[str], line: float | None = None) -> list[str]:
    """Above each table (operator 2026-12-06): the books that supplied a best price used in the table's period,
    for All and for Four."""
    if books is None or books.empty:
        return []
    b = books[books.lane.eq(lane) & books.day.astype(str).isin(days)]
    if line is not None and lane != "saves":            # Saves pool every goalie line
        b = b[pd.to_numeric(b.line, errors="coerce").eq(line)]
    names = lambda scope: ", ".join(sorted({BOOK_NAMES.get(k, k) for k in b[b.scope.eq(scope)].book.dropna()},
                                           key=str.lower)) or "none"
    return [f"All books: {names('All books')}.  ", f"Four books: {names('Your four books')}.", ""]


def band_side_tables(part: pd.DataFrame, periods: tuple, books: pd.DataFrame | None = None,
                     as_of: str | None = None) -> list[str]:
    """Per lane and line one table: EV band rows with Over and Under under each band, and all books beside the four
    books as columns, one column per period (operator 2026-12-06)."""
    scopes = (("All", "All books"), ("Four", "Your four books"))
    cols = [f"{short} {name}" for short, _ in scopes for name, _ in periods]
    lines = ["## Every EV band", ""]
    for (lane, line), g in part.groupby(["lane", "line"], sort=True):
        title = f"{lane} (all lines)" if lane == "saves" else f"{lane} {line}"
        weeks = set().union(*(w for _, w in periods))
        days = {d for d in (books.day.astype(str).unique() if books is not None and len(books) else [])
                if as_of and week_ending(d, as_of) in weeks}
        lines += [f"### {title}", ""] + books_line(books, lane, days, line) + ["| Side | EV | " + " | ".join(cols) + " |", "|---|---|" + "---:|" * len(cols)]
        for side in ("OVER", "UNDER"):          # by side, then EV (operator 2026-12-06)
            for band in EV_LABELS:
                b = g[g.ev_band.astype(str).eq(band) & g.side.eq(side)]
                cells = []
                for _, scope in scopes:
                    for _, weeks in periods:
                        s = b[b.books.eq(scope) & b.week.isin(weeks)]
                        n = int(s.plays.sum())
                        roi = f"{100 * (s.roi * s.plays).sum() / n:+.1f}" if n else ""
                        cells.append(f"{'0.0' if roi in ('+0.0', '-0.0') else roi} ({n})" if n else "–")
                if any(c != "–" for c in cells):
                    lines.append(f"| {side.title()} | {band_label(band)} | " + " | ".join(cells) + " |")
        lines.append("")
    return lines


REVIEW_REGISTER = ROOT / "backend/nhl/config/nhl_weekly_review_register_v1.json"


def load_register(path: Path = REVIEW_REGISTER) -> dict:
    return json.loads(path.read_text()) if path.is_file() else {}


def review_lines(grid: pd.DataFrame, register: dict | None, periods: tuple, items: bool = True) -> list[str]:
    """Earlier findings with this review's numbers, then the tests, shadows and open backlog items to check
    (operator 2026-12-06: reviewed every week, decisions documented in the register)."""
    if not register:
        return []
    part = grid[grid.split.eq(MARKET_SPLIT[0][0])] if len(grid) else grid
    cols = [name for name, _ in periods]
    lines = ["## Findings to review", "",
             "Decision: KEEP, TRY, WATCH or REJECT; PENDING until you decide. Change it in "
             "`backend/nhl/config/nhl_weekly_review_register_v1.json`. Cell = ROI % (plays), market lines."
             + (f" Baseline: week ending {register['baseline_week']}; decisions start at the {register['first_decisions']} review."
                if register.get("baseline_week") else ""), "",
             "| Id | Decision | Finding | Books | " + " | ".join(cols) + " | Source | Note |",
             "|---|---|---|---|" + "---:|" * len(cols) + "---|---|"]
    order = lambda f: (min(("OVER", "UNDER").index(x) for x in f["sides"]) + 0.5 * (len(f["sides"]) > 1),
                       min(EV_LABELS.index(b) for b in f["bands"]))
    for f in sorted(register.get("findings", []), key=order):     # by side, then EV
        sel = (part[part.lane.eq(f["lane"]) & part.line.eq(f["line"]) & part.side.isin(f["sides"])
                    & part.ev_band.astype(str).isin(f["bands"])] if len(part) else part)
        for scope in f["books"]:
            cells = []
            for _, weeks in periods:
                s = sel[sel.books.eq(scope) & sel.week.isin(weeks)] if len(sel) else sel
                n = int(s.plays.sum()) if len(s) else 0
                roi = f"{100 * (s.roi * s.plays).sum() / n:+.1f}" if n else ""
                cells.append(f"{'0.0' if roi in ('+0.0', '-0.0') else roi} ({n})" if n else "–")
            short = "All" if scope == "All books" else "Four"
            lines.append(f"| {f['id']} | {f['decision']}{f' ({decided})' if (decided := f.get('decided')) else ''} | {f['finding']} | {short} | " + " | ".join(cells)
                         + f" | {f['source']} | {f.get('note', '')} |")
    lines.append("")
    if items and register.get("items"):
        lines += ["## Tests, shadows and backlog items to review", "",
                  "| Backlog | Item | Kind | Status | Check |", "|---|---|---|---|---|"]
        lines += [f"| {i['backlog']} | {i['item']} | {i['kind']} | {i['status']} | {i['check']} |" for i in register["items"]]
        lines.append("")
    return lines


def _intro(rescored_note: bool) -> str:
    return ("Every priced prediction of the current production models on market lines (2+ books price both sides before "
            "the prediction), both sides, no search settings, at the best price quoted before the prediction. EV = model "
            "probability x decimal price - 1, 10-point bands, negative bands included; Over and Under under each band; "
            "All = best price at all books, Four = best price at your four books. Cell = ROI % per unit staked (plays); "
            "– = no plays. Above each table: the books that gave a best price used in it. Thin lines (fewer than 2 books, mostly alternate lines) are kept in `ev_band_weeks.csv`."
            + ((" * includes SOG V2's rescored predictions (same fit, before its first published slate on 2026-11-15)."
                if sog_model_key() == SOG_V2_IDENTITY else
                " * SOG is MATCHUP_SOG; before it became production on 2026-12-13 its shadow predictions are used (from "
                "2026-11-16, those before 2026-12-09 scored after the fact).") if rescored_note else "") + " Points start with the current model (2026-11-17); Saves with theirs (2026-11-02), all goalie lines pooled.")


def render_weeks(grid: pd.DataFrame, as_of: str, rescored_weeks: set[str], register: dict | None = None,
                 books: pd.DataFrame | None = None) -> str:
    """The weekly EV band view (operator 2026-12-06): market lines only, every EV band (negative included), columns
    last week, current week and past four weeks for all books, then the same for the four books."""
    last = (date.fromisoformat(as_of) - timedelta(days=7)).isoformat()
    four = {(date.fromisoformat(as_of) - timedelta(days=7 * k)).isoformat() for k in range(4)}
    star = "*" if four & rescored_weeks else ""
    periods = (("last week", {last}), ("current week", {as_of}), ("past 4 weeks", four))
    lines = [f"# NHL EV bands by week — week ending {as_of}", "",
             f"Current week = {week_label(as_of)}; last week = {week_label(last)}; past 4 weeks = "
             f"{week_label(min(four))[:5]} to {as_of[5:]}{star} (review weeks run Sunday to Saturday, reviewed Sunday).", "",
             _intro(bool(star)) + " Rebuilt by the weekly evaluation; the monthly view (`ev_band_month.md`) every fourth "
             "Sunday.", ""]
    part = grid[grid.split.eq(MARKET_SPLIT[0][0])] if len(grid) else grid
    if part.empty:
        return "\n".join(lines + ["No priced predictions."]) + "\n"
    return "\n".join(lines + review_lines(grid, register, periods) + band_side_tables(part, periods, books, as_of)) + "\n"


def render_month(grid: pd.DataFrame, as_of: str, rescored_weeks: set[str], register: dict | None = None,
                 books: pd.DataFrame | None = None) -> str:
    """The monthly EV band view (operator 2026-12-06, every fourth Sunday): month = the past four review weeks, beside
    the season since each current model's start; all books then the four books as columns."""
    four = {(date.fromisoformat(as_of) - timedelta(days=7 * k)).isoformat() for k in range(4)}
    season = set(grid.week) if len(grid) else set()
    star = "*" if season & rescored_weeks else ""
    periods = (("month", four), ("season", season))
    first = min(season) if season else as_of
    lines = [f"# NHL EV bands by month — month ending {as_of}", "",
             f"Month = past 4 weeks, {week_label(min(four))[:5]} to {as_of[5:]}; season = since each current model's start "
             f"(weeks {week_label(first)[:5]} to {as_of[5:]}{star}). Monthly reviews run every fourth Sunday; next month "
             f"ends {(date.fromisoformat(as_of) + timedelta(days=28)).isoformat()}.", "",
             _intro(bool(star)) + " Rebuilt by the weekly evaluation in a month-ending week.", ""]
    part = grid[grid.split.eq(MARKET_SPLIT[0][0])] if len(grid) else grid
    if part.empty:
        return "\n".join(lines + ["No priced predictions."]) + "\n"
    return "\n".join(lines + review_lines(grid, register, periods, items=False) + band_side_tables(part, periods, books, as_of)) + "\n"


def band_label(band: str) -> str:
    """"-40..-30" -> "−40 to −30", "10..20" -> "+10 to +20" (as in the 12-01 tables)."""
    if ".." not in band:
        return band.replace("-", "−").replace("<", "below ").replace("60+", "+60 and up")
    lo, hi = (int(x) for x in band.split(".."))
    fmt = lambda v: f"{v:+d}".replace("-", "−") if v else "0"
    return f"{fmt(lo)} to {fmt(hi)}"


def attach_prices(rows: pd.DataFrame, prices: pd.DataFrame, scope: str = "my_books") -> pd.Series:
    """Best decimal price on each row's selected side at the operator's books, or at every book with
    ``scope="all_books"`` (NaN when unquoted)."""
    mine = prices[prices.price_scope.eq(scope)]
    found = {(r.lane, int(r.game_id), int(r.player_id), float(r.line), r.quote_side): float(r.decimal_price)
             for r in mine.itertuples()}
    return pd.Series([found.get((lane, int(g), int(p), float(line), side), np.nan) for lane, g, p, line, side in
                      zip(rows.lane, rows.game_id, rows.player_id, rows.line, rows.selected_side)],
                     index=rows.index, dtype=float)


GRADE_ROOT = ROOT / "artifacts/operational/nhl/cross_market_shadow/grades"


def moneyline_shadow_records(grade_root: Path = GRADE_ROOT, *, last_day: str | None = None) -> pd.DataFrame:
    """Daily W/L of the cross-market Moneyline shadow model from its graded results.

    Summaries written before the shadow appeared in them (2026-10-14..10-25)
    do not carry it, so the record comes from the grade packages. A game graded
    more than once keeps its latest grade.
    """
    parts = []
    for path in sorted(Path(grade_root).glob("state=*/grade=*/graded_moneyline_shadow_results.csv")):
        frame = pd.read_csv(path)
        if {"slate_date", "game_id", "correct", "evaluation_status", "control_name"} - set(frame.columns):
            continue
        parts.append(frame[["slate_date", "game_id", "correct", "evaluation_status", "control_name",
                            "grading_timestamp_utc"]])
    if not parts:
        return pd.DataFrame(columns=["slate_date", "lane", "model", "wins", "losses"])
    rows = pd.concat(parts, ignore_index=True)
    rows = rows[rows.evaluation_status.eq("REGULAR_SEASON_GRADED") & rows.correct.notna()]
    if last_day:
        rows = rows[rows.slate_date.astype(str).le(last_day)]
    rows = rows.sort_values("grading_timestamp_utc").drop_duplicates(["slate_date", "game_id"], keep="last")
    correct = rows.correct.astype(str).str.lower().isin(["true", "1"])
    out = (rows.assign(wins=correct.astype(int), losses=(~correct).astype(int))
           .groupby(["slate_date", "control_name"], as_index=False)[["wins", "losses"]].sum())
    return out.rename(columns={"control_name": "model"}).assign(lane="moneyline")[
        ["slate_date", "lane", "model", "wins", "losses"]]


def model_records(summaries: dict[str, dict], extra: pd.DataFrame | None = None) -> pd.DataFrame:
    """W/L per model and shadow from the governed summaries."""
    out = []
    for day, s in summaries.items():
        m = s.get("models") or {}
        for lane in ("moneyline", "puck_line"):
            for role, v in (m.get(lane) or {}).items():
                if isinstance(v, dict) and "correct" in v:
                    identity = v.get("model_identity") or {}
                    name = identity.get("model_version") or identity.get("control_name") or identity.get("name") or role
                    out.append((day, lane, name, int(v["correct"]), int(v["incorrect"])))
        for name, v in (m.get("sog") or {}).items():
            if isinstance(v, dict) and "overall" in v and day >= SOG_START:
                label = "production" if name == "reference" else f"shadow: {name}"
                out.append((day, "sog", label, int(v["overall"]["wins"]), int(v["overall"]["losses"])))
        shrunk = ((s.get("sog_shrunk_rate_k180_shadow") or {}).get("latest_pregame") or {}).get("overall") or {}
        if shrunk and day >= SOG_START:
            out.append((day, "sog", "shadow: SHRUNK_180 (latest pregame)", int(shrunk["wins"]), int(shrunk["losses"])))
        hgb_sog = ((s.get("sog_count_hgb_shadow") or {}).get("latest_pregame") or {}).get("overall") or {}
        if hgb_sog and day >= SOG_START:
            out.append((day, "sog", "shadow: HGB count model (latest pregame)", int(hgb_sog["wins"]), int(hgb_sog["losses"])))
        formula = ((s.get("sog_formula_shadow") or {}).get("latest_pregame") or {}).get("overall") or {}
        if formula and day >= SOG_START:
            out.append((day, "sog", "shadow: Poisson formula (latest pregame)", int(formula["wins"]), int(formula["losses"])))
        points = m.get("points") or {}
        evaluation = (points.get("authority_context") or {}).get("hgb_evaluation") or {}
        hgb = (evaluation.get("metrics") or {}).get("selected_side_record") or {}
        hgb_production = evaluation.get("role") == "PRODUCTION" or (not evaluation.get("role") and day >= POINTS_START)
        if hgb and hgb_production:
            out.append((day, "points", "production: HGB", int(hgb["wins"]), int(hgb["losses"])))
            phoenix = evaluation.get("phoenix_same_capture_selected_side_record") or {}
            if phoenix:
                out.append((day, "points", "shadow: Phoenix (same players)", int(phoenix["wins"]), int(phoenix["losses"])))
        saves = (m.get("saves") or {}).get("reference") or {}
        if "overall" in saves:
            out.append((day, "saves", "production", int(saves["overall"]["wins"]), int(saves["overall"]["losses"])))
    frame = pd.DataFrame(out, columns=["slate_date", "lane", "model", "wins", "losses"])
    if extra is not None and len(extra):
        # Summary records come first, so a day the summary already covers keeps them.
        frame = pd.concat([frame, extra[extra.slate_date.isin(list(summaries))]], ignore_index=True)
    # After the Moneyline cutover the same model fills two roles; count it once.
    frame = frame.drop_duplicates(["slate_date", "lane", "model"])
    totals = frame.groupby(["lane", "model"]).wins.transform("sum") + frame.groupby(["lane", "model"]).losses.transform("sum")
    return frame[totals > 0].reset_index(drop=True)


def enrich(rows: pd.DataFrame) -> pd.DataFrame:
    rows = rows.copy()
    rows["win"] = rows.grading_state.eq("WIN").astype(int)
    rows["p_pick"] = np.where(rows.selected_side.eq("OVER"), rows.p_over, 1 - rows.p_over)
    rows["y_over"] = np.where(rows.selected_side.eq("OVER"), rows.win, 1 - rows.win)
    rows["band"] = rows.p_over.map(baseline._band)
    if "market_p_over" in rows:
        rows["market_p_pick"] = np.where(rows.selected_side.eq("OVER"), rows.market_p_over, 1 - rows.market_p_over)
        rows["gap"] = rows.p_pick - rows.market_p_pick
        rows["gap_band"] = gap_band(rows.gap)
    return rows


def quality(rows: pd.DataFrame) -> dict:
    if rows.empty:
        return {"n": 0}
    p = np.clip(rows.p_over.to_numpy(float), 1e-6, 1 - 1e-6)
    y = rows.y_over.to_numpy(int)
    return {"n": int(len(rows)), "wins": int(rows.win.sum()), "losses": int(len(rows) - rows.win.sum()),
            "win_rate": float(rows.win.mean()), "mean_pick_probability": float(rows.p_pick.mean()),
            "brier": float(np.mean((p - y) ** 2)),
            "log_loss": float(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p)))}


def segments(rows: pd.DataFrame, min_n: int = MIN_SEGMENT) -> pd.DataFrame:
    """Lane x line x side x band: realized win rate minus mean predicted confidence."""
    g = rows.groupby(["lane", "line", "selected_side", "band"], observed=True)
    out = g.agg(n=("win", "size"), wins=("win", "sum"), win_rate=("win", "mean"), predicted=("p_pick", "mean")).reset_index()
    out["gap"] = out.win_rate - out.predicted
    return out[out.n >= min_n].sort_values("gap")


def update_improvement_log(log: dict, seg: pd.DataFrame, as_of: str,
                           models: dict[str, str] | None = None) -> tuple[dict, list[str], list[str]]:
    """Add newly flagged segments and record each open entry's state for this week.

    Status values set by hand (TESTING, PROMOTED, REJECTED, WATCH, RESOLVED,
    RETIRED_MODEL) are never changed here; RETIRED_MODEL entries get no new
    history. `models` maps lane to the current model's key; keys then start
    with it, so a new model's segments become new entries. Returns the log
    and the ids that are new or recurring this week.
    """
    log = {"schema_version": "NHL_MODEL_IMPROVEMENT_LOG_V1", "entries": [], **log}
    entries = {e["key"]: e for e in log["entries"]}
    flagged = seg[(seg.n >= MIN_SEGMENT) & (seg.gap.abs() >= FLAG_GAP)]
    new, recurring = [], []
    seen = set()
    for r in flagged.itertuples():
        level = getattr(r, "level", "all")
        # All-predictions keys keep their original form; two-sided segments are separate entries.
        key = (f"{r.lane}|{r.line}|{r.selected_side}|{r.band}" if level == "all"
               else f"{level}|{r.lane}|{r.line}|{r.selected_side}|{r.band}")
        model = (models or {}).get(r.lane)
        if model:
            key = f"{model}|{key}"
        seen.add(key)
        point = {"as_of": as_of, "n": int(r.n), "win_rate": round(float(r.win_rate), 4),
                 "predicted": round(float(r.predicted), 4), "gap": round(float(r.gap), 4), "flagged": True}
        direction = "overconfident" if r.gap < 0 else "underconfident"
        if key not in entries:
            entry = {"id": f"IMP-{len(entries) + 1:03d}", "key": key, "level": level, "lane": r.lane,
                     **({"model": model} if model else {}), "line": float(r.line),
                     "side": r.selected_side, "band": r.band, "first_flagged": as_of, "status": "OPEN",
                     "finding": (f"{'two-sided lines: ' if level == 'two_sided' else ''}"
                                 f"{r.lane} {r.line} {r.selected_side}, P(over) {r.band}: model is {direction} "
                                 f"(wins {100 * r.win_rate:.1f}% vs {100 * r.predicted:.1f}% expected, n={int(r.n)})."),
                     "suggested_checks": ("Check this group's feature inputs against training; compare with the market on "
                                          "two-sided lines; test a calibration layer as a shadow." if r.gap < 0 else
                                          "Model may be too cautious here; check whether the market agrees before "
                                          "trusting larger confidence."),
                     "hypothesis": "", "next_step": "", "history": []}
            entries[key] = entry
            new.append(entry["id"])
        entry = entries[key]
        if not entry["history"] or entry["history"][-1]["as_of"] != as_of:
            entry["history"].append(point)
        if entry["id"] not in new:
            recurring.append(entry["id"])
        entry["last_flagged"] = as_of
        entry["weeks_flagged"] = sum(1 for h in entry["history"] if h.get("flagged"))
    for key, entry in entries.items():
        if key in seen or entry["status"] == "RETIRED_MODEL":
            continue
        if not entry["history"] or entry["history"][-1]["as_of"] != as_of:
            entry["history"].append({"as_of": as_of, "flagged": False})
        clear = 0
        for h in reversed(entry["history"]):
            if h.get("flagged"):
                break
            clear += 1
        if entry["status"] == "OPEN" and clear >= CLEAR_WEEKS:
            entry["status"] = "OPEN_CLEAR_3_WEEKS"
    log["entries"] = sorted(entries.values(), key=lambda e: e["id"])
    log["updated_as_of"] = as_of
    return log, new, recurring


def render_log(log: dict) -> str:
    lines = ["# NHL model improvement log", "",
             "Generated by the weekly model evaluation from segments whose results differ from the model's",
             f"confidence by at least {int(FLAG_GAP * 100)} points (n >= {MIN_SEGMENT}), at two levels: all",
             "predictions, and two-sided lines only (marked \"(two-sided)\"). Edit status, hypothesis and",
             "next_step in `model_improvement_log.json`; the weekly run keeps hand-set statuses",
             "(TESTING, PROMOTED, REJECTED, WATCH, RESOLVED). Rules for acting on an entry:",
             "`docs/nhl/model_promotion_rules.md`.", "",
             "Segments are measured on each lane's current production model only (from 2026-11-15); entries "
             "flagged before then pooled retired models with the current ones and are RETIRED_MODEL "
             "(history kept, no longer tracked).", "",
             f"Updated as of {log.get('updated_as_of')}.", "",
             "| Id | Status | Segment | First flagged | Weeks flagged | Latest gap | Finding |",
             "|---|---|---|---|---:|---:|---|"]
    for e in log["entries"]:
        last = next((h for h in reversed(e["history"]) if h.get("flagged")), {})
        level = " (two-sided)" if e.get("level") == "two_sided" else ""
        lines.append(f"| {e['id']} | {e['status']} | {e['lane']} {e['line']} {e['side']} {e['band']}{level} | "
                     f"{e['first_flagged']} | {e.get('weeks_flagged', 0)} | "
                     f"{100 * last.get('gap', 0):+.1f} pts | {e['finding']} |")
    return "\n".join(lines) + "\n"


def _pct(x: float) -> str:
    return f"{100 * x:.1f}%"


def split_current(rows: pd.DataFrame, current: dict[str, list[str]]) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(rows scored by each lane's current production model, the rest)."""
    keep = pd.Series(False, index=rows.index)
    for lane, days in current.items():
        keep |= rows.lane.eq(lane) & rows.slate_date.astype(str).isin(days)
    return rows[keep].reset_index(drop=True), rows[~keep].reset_index(drop=True)


def two_sided_rows(rows: pd.DataFrame) -> pd.DataFrame:
    """Rows on a two-sided line; empty when no row carries two-sided evidence."""
    if "two_sided" not in rows:
        return rows.iloc[0:0]
    return rows[rows.two_sided.fillna(False).astype(bool)]


def _wl(frame: pd.DataFrame) -> str:
    return f"{int(frame.win.sum())}-{int(len(frame) - frame.win.sum())}"


def render(as_of: str, week: list[str], records: pd.DataFrame, rows: pd.DataFrame, pulse: str | None,
           log_note: str = "", schedule_note: str = "", shadow_rows: pd.DataFrame | None = None,
           current_starts: dict[str, str] | None = None, ev_rows: pd.DataFrame | None = None,
           placed: pd.DataFrame | None = None, search_source: pd.DataFrame | None = None) -> str:
    wk = rows[rows.slate_date.isin(week)]
    starts = current_starts or {"sog": SOG_START, "points": POINTS_START}
    lines = [f"# NHL weekly model evaluation — week ending {as_of}", "",
             *([schedule_note, ""] if schedule_note else []),
             f"Week: {week[0]} to {week[-1]} ({len(set(wk.slate_date))} slates with production rows). "
             f"W-L table season to date: SOG (production and shadows) from {SOG_START}, Points HGB as production "
             f"from {POINTS_START}, Moneyline, Puck Line and Saves from 2026-10-01. Every other table covers the "
             f"current production model only: SOG HGB from {starts.get('sog', '—')}, Points (current model identity) "
             f"from {starts.get('points', '—')}; retired models appear only in the gap table, labelled. "
             "Governed grades only. "
             f"Two-sided lines from {TWO_SIDED_START}: only picks whose exact line had the same book or prediction "
             "market quoting both Over and Under before the prediction (`backend/nhl/two_sided_lines.py`).", "",
             "## Where every model stands (W-L)", "",
             "| Lane | Model | Week | Win % | Season | Win % |", "|---|---|---:|---:|---:|---:|"]
    for (lane, model), g in records.groupby(["lane", "model"], sort=True):
        w = g[g.slate_date.isin(week)]
        ww, wl, sw, sl = int(w.wins.sum()), int(w.losses.sum()), int(g.wins.sum()), int(g.losses.sum())
        lines.append(f"| {lane} | {model} | {ww}-{wl} | {_pct(ww / (ww + wl)) if ww + wl else '—'} | "
                     f"{sw}-{sl} | {_pct(sw / (sw + sl)) if sw + sl else '—'} |")
    lines += ["", "## Probability quality (production SOG and Points HGB)", "",
              "Brier and log loss on P(over); lower is better. Mean pick probability vs actual win rate shows calibration.", "",
              "| Lane | Window | n | W-L | Win % | Mean pick prob | Brier | Log loss |", "|---|---|---:|---:|---:|---:|---:|---:|"]
    for lane in ("sog", "points"):
        for label, frame in (("week", wk[wk.lane == lane]), ("season", rows[rows.lane == lane])):
            q = quality(frame)
            if q["n"]:
                lines.append(f"| {lane} | {label} | {q['n']} | {q['wins']}-{q['losses']} | {_pct(q['win_rate'])} | "
                             f"{_pct(q['mean_pick_probability'])} | {q['brier']:.4f} | {q['log_loss']:.4f} |")
    two = two_sided_rows(rows)
    wk_two = two[two.slate_date.isin(week)]
    lines += ["", "## Two-sided lines (production SOG and Points HGB)", "",
              "The same measures on picks whose line had a two-sided quote: the level where the model meets the market. "
              "Share = two-sided picks out of all settled picks on slates with quote evidence.", "",
              "| Lane | Window | n | Share | W-L | Win % | Mean pick prob | Brier | Log loss |",
              "|---|---|---:|---:|---:|---:|---:|---:|---:|"]
    for lane in ("sog", "points"):
        for label, frame, base in (("week", wk_two[wk_two.lane == lane], wk[wk.lane == lane]),
                                   ("season", two[two.lane == lane], rows[rows.lane == lane])):
            q = quality(frame)
            covered = base.two_sided.notna().sum() if "two_sided" in base else 0
            if q["n"]:
                lines.append(f"| {lane} | {label} | {q['n']} | {_pct(q['n'] / covered)} | {q['wins']}-{q['losses']} | "
                             f"{_pct(q['win_rate'])} | {_pct(q['mean_pick_probability'])} | {q['brier']:.4f} | "
                             f"{q['log_loss']:.4f} |")
    lines += ["", "## By line and side (week / season)", "",
              "| Lane | Line | Side | Week W-L | Week two-sided | Season W-L | Season win % | Season two-sided | Two-sided win % |",
              "|---|---:|---|---:|---:|---:|---:|---:|---:|"]
    for (lane, line, side), g in rows.groupby(["lane", "line", "selected_side"]):
        w = g[g.slate_date.isin(week)]
        t = two_sided_rows(g)
        tw = t[t.slate_date.isin(week)]
        lines.append(f"| {lane} | {line} | {side} | {_wl(w)} | {_wl(tw)} | {_wl(g)} | {_pct(g.win.mean())} | "
                     f"{_wl(t)} | {_pct(t.win.mean()) if len(t) else '—'} |")
    gaps = gap_table(pd.concat([rows, shadow_rows], ignore_index=True) if shadow_rows is not None else rows, week)
    lines += ["", "## Model vs market by gap (two-sided lines, season to date)", "",
              "Gap = model probability on its side minus the market's no-vig probability on that side "
              "(median across books). Lower log loss is better; the closer of the two shows who forecast better. "
              f"`{FORMULA_LANE}` is the Poisson formula: production until {FORMULA_SHADOW_START}, the "
              "`sog_poisson_formula_shadow` lane after (latest pregame capture per player-game). "
              f"`{RETIRED_POINTS_LANE}` is production Points before the current model; for history only.", "",
              "| Lane | Gap | Side | Week W-L | Season W-L | Win % | Model | Market | Log loss model | Log loss market |",
              "|---|---|---|---:|---:|---:|---:|---:|---:|---:|"]
    for r in gaps.itertuples():
        lines.append(f"| {r.lane} | {r.gap_band} | {r.side} | {r.week_wins}-{r.week_losses} | {r.wins}-{r.losses} | "
                     f"{_pct(r.win_rate)} | {_pct(r.model_p)} | {_pct(r.market_p)} | "
                     f"{r.log_loss_model:.4f} | {r.log_loss_market:.4f} |")
    if gaps.empty:
        lines.append("| — | no priced two-sided rows | | | | | | | | |")
    src = search_source if search_source is not None and len(search_source) else rows   # both sides when given
    searches = search_table(src, week)
    lines += ["", "## Your searches vs the market (current models, season to date)", "",
              "The operator's 8rain searches as saved in the station (EV or Edge, Fair Odds range) applied to the current models' "
              "predictions on both sides of two-sided lines, at the best price quoted before the prediction at BetOnline, "
              "Novig, Kalshi or Pinnacle, after Novig's taker fee (the station's filters include fees). Market = the median no-vig "
              "probability on that side across books, as in the gap table. A search finds real edge only if its win rate beats "
              "the market, not just the model; the price has to beat the market too for a profit. "
              "Price beats market = share of plays whose price was better than market fair (NHL Backlog P2.55).", "",
              "| Search | Plays | Per slate | Week W-L | Season W-L | Win % | Model | Market | Price | ROI | Price beats market |",
              "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for r in searches.itertuples():
        lines.append(f"| {r.search} | {r.plays} | {r.per_slate:.1f} | {r.week_wins}-{r.week_losses} | "
                     f"{r.wins}-{r.losses} | {_pct(r.win_rate)} | {_pct(r.model_p)} | {_pct(r.market_p)} | "
                     f"{_pct(r.price_p)} | {100 * r.roi:+.1f}% | {_pct(r.price_beats_market)} |")
    if searches.empty:
        lines.append("| — | no priced plays | | | | | | | | | |")
    weekly = week_search_table(src, week)
    lines += ["", "## Your searches this week (all books, then your four books)", "",
              "The same searches on this week's plays only. All books = the best price quoted before the prediction at any "
              "book; your four books = BetOnline, Novig, Kalshi or Pinnacle. Plays differ between the two because the "
              "search's edge is measured against each scope's best price. These are the models' qualifying plays, not the "
              "wagers you placed (those are in the station dailies).", "",
              "| Books | Search | Plays | W-L | Win % | Model | Market | Price | ROI | Price beats market |",
              "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for r in weekly.itertuples():
        lines.append(f"| {r.books} | {r.search} | {r.plays} | {r.wins}-{r.losses} | {_pct(r.win_rate)} | {_pct(r.model_p)} | "
                     f"{_pct(r.market_p)} | {_pct(r.price_p)} | {100 * r.roi:+.1f}% | {_pct(r.price_beats_market)} |")
    if weekly.empty:
        lines.append("| — | no priced plays this week | | | | | | | | |")
    lines += ["", "## Week from zero: every prediction by EV band", "",
              "Every priced prediction of the current models this week, both sides (the model's pick and the other side), "
              "no search settings, at the best price quoted before the prediction: all books, then your four books. "
              "EV = model probability x decimal price - 1, in 10-point bands. Cell = ROI per unit staked (plays). Below it, "
              "the current practice in the same bands: your searches' plays (four books) and your placed SOG and Points "
              "wagers (station dailies, EV from the station's No-Vig at the price taken).", ""]
    ev_rows = ev_rows if ev_rows is not None else pd.DataFrame()
    grids = []
    if not ev_rows.empty:
        grids += [("All books", ev_grid(ev_rows, "decimal_price_all")), ("Your four books", ev_grid(ev_rows, "decimal_price"))]
    lines += grid_lines(grids) if grids else ["No priced predictions this week."]
    practice = []
    swk = src[src.slate_date.astype(str).isin(week)]
    srows = search_rows(swk) if "decimal_price" in swk and len(swk) else pd.DataFrame()
    if not srows.empty:
        practice.append(("Searches (four books)", ev_grid(srows, "decimal_price")))
    if placed is not None and not placed.empty:
        practice.append(("Placed wagers", ev_grid(placed, "decimal_price")))
    lines += ["", "Current practice in the same bands:", ""]
    lines += grid_lines(practice) if practice else ["No search plays or placed wagers this week."]
    seg = segments(rows)
    lines += ["", f"## Areas for improvement (season, segments with at least {MIN_SEGMENT} picks)", "",
              "Gap = actual win rate minus the model's average confidence in its pick. Negative means overconfident.", "",
              "| Lane | Line | Side | Band | n | Win % | Predicted | Gap |", "|---|---:|---|---|---:|---:|---:|---:|"]
    for r in pd.concat([seg.head(6), seg.tail(3)]).drop_duplicates().itertuples():
        lines.append(f"| {r.lane} | {r.line} | {r.selected_side} | {r.band} | {r.n} | {_pct(r.win_rate)} | {_pct(r.predicted)} | {100 * r.gap:+.1f} pts |")
    seg_two = segments(two)
    lines += ["", f"Two-sided lines only (at least {MIN_SEGMENT} picks):", "",
              "| Lane | Line | Side | Band | n | Win % | Predicted | Gap |", "|---|---:|---|---|---:|---:|---:|---:|"]
    for r in pd.concat([seg_two.head(6), seg_two.tail(3)]).drop_duplicates().itertuples():
        lines.append(f"| {r.lane} | {r.line} | {r.selected_side} | {r.band} | {r.n} | {_pct(r.win_rate)} | {_pct(r.predicted)} | {100 * r.gap:+.1f} pts |")
    if log_note:
        lines += ["", "## Improvement log", "", log_note]
    lines += ["", "## Data health", "", f"Latest player performance pulse: `{pulse}`" if pulse else "Player performance pulse: no revision found.", "",
              "## Not yet covered", "", "- Closing-line value.",
              "- Moneyline and Puck Line probability quality (W-L only above).", ""]
    return "\n".join(lines)


PULSE_REVISIONS = ROOT / "artifacts/analysis/nhl/player_performance_pulse/2026-10-07_final/revisions"
PULSE_SCRIPT = ROOT / "backend/nhl/scripts/extend_nhl_player_performance_pulse.py"


def refresh_pulse(as_of: str, revisions: Path = PULSE_REVISIONS) -> str | None:
    """Create the week's pulse revision if it is missing; returns a failure note or None."""
    if (revisions / f"as_of={as_of}" / "summary.json").is_file():
        return None
    import subprocess
    import sys
    done = subprocess.run([sys.executable, str(PULSE_SCRIPT), "--as-of-date", as_of],
                          cwd=ROOT, capture_output=True, text=True)
    if done.returncode != 0:
        return f"pulse revision for {as_of} failed (exit {done.returncode})"
    return None


def latest_pulse(as_of: str | None = None, revisions: Path = PULSE_REVISIONS) -> str | None:
    """The newest valid pulse verdict, marked stale when it predates the report week's last day."""
    from backend.nhl.scripts.extend_nhl_player_performance_pulse import verdict_line
    for path in sorted(revisions.glob("as_of=*/summary.json"), reverse=True):
        s = json.loads(path.read_text())
        if s.get("revision") == 3 and "artifact_audit" in s:
            invalid = sum(c.get("INVALID_PRODUCTION_TRANSITION_EVIDENCE", 0) for c in s["production_evidence_counts_by_lane"].values())
            line = verdict_line(s, invalid)
            pulse_date = path.parent.name.split("=", 1)[1]
            return line if not as_of or pulse_date >= as_of else f"STALE (as of {pulse_date}, report {as_of}): {line}"
    return None


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--as-of", required=True, help="last slate date in the week, YYYY-MM-DD")
    ap.add_argument("--days", type=int, default=7)
    args = ap.parse_args()
    tempfile.tempdir = str(ROOT / "tmp")  # repo-only scratch for the governed graders
    Path(tempfile.tempdir).mkdir(exist_ok=True)
    week = _days((date.fromisoformat(args.as_of) - timedelta(days=args.days - 1)).isoformat(), args.as_of)
    summaries = {d: s for d in _days("2026-10-01", args.as_of) if (s := _summary(d))}
    records = model_records(summaries, moneyline_shadow_records(last_day=args.as_of))
    frames = []
    for lane, start in (("sog", SOG_START), ("points", POINTS_START)):
        for day in _days(start, args.as_of):
            if day in summaries:
                r = _cached_rows(lane, day, summaries[day]["summary_identity"])
                if not r.empty:
                    frames.append(r.assign(lane=lane))
    for day in _days(SOG_START, args.as_of):
        if day not in summaries:
            continue
        if day < FORMULA_SHADOW_START:
            r = _cached_rows("sog", day, summaries[day]["summary_identity"])
        else:
            r = formula_shadow_rows(day, summaries[day])
        if not r.empty:
            frames.append(r.assign(lane=FORMULA_LANE))
    rows = pd.concat(frames, ignore_index=True)
    rows["two_sided"] = pd.Series(pd.NA, index=rows.index, dtype="boolean")
    rows["market_p_over"] = np.nan
    loaded: list = []

    def load_candidates() -> list:
        if not loaded:
            loaded.append(two_sided_lines.candidate_export.load_candidates(OPERATIONAL)[0])
        return loaded[0]

    for day in _days(TWO_SIDED_START, args.as_of):
        on_day = rows.slate_date.eq(day)
        if not on_day.any():
            continue
        keys = _cached_two_sided_keys(day, load_candidates)
        for lane, key_lane in (("sog", "sog"), ("points", "points"), (FORMULA_LANE, "sog")):
            mask = on_day & rows.lane.eq(lane)
            rows.loc[mask, "two_sided"] = mark_two_sided(rows[mask], keys.get(key_lane))
            rows.loc[mask, "market_p_over"] = market_p_over(rows[mask], keys.get(key_lane))
            rows.loc[mask, "market_books"] = market_books(rows[mask], _cached_market_books(day, load_candidates).get(key_lane))
    rows = enrich(rows)
    # The formula lane appears only in the model-vs-market gap table.
    shadow_rows = rows[rows.lane.eq(FORMULA_LANE)]
    rows = rows[~rows.lane.eq(FORMULA_LANE)].reset_index(drop=True)
    # Every table but the W-L one covers the current production model of each
    # lane (same rule as the plus-money price view). Earlier SOG production is
    # the formula lane; earlier Points production goes to the gap table, labelled.
    from backend.nhl.scripts.report_nhl_sog_points_price_view import current_points_identity, lane_days
    current = lane_days(summaries, args.as_of)
    rows, retired = split_current(rows, current)
    shadow_rows = pd.concat([shadow_rows, retired[retired.lane.eq("points")].assign(lane=RETIRED_POINTS_LANE)],
                            ignore_index=True)
    current_starts = {lane: days[0] for lane, days in current.items() if days}
    from backend.nhl.scripts.report_nhl_sog_points_price_view import _cached_prices
    rows["decimal_price"] = np.nan
    rows["decimal_price_all"] = np.nan
    ev_parts, price_books = [], []
    for day in sorted(set(rows.slate_date.astype(str))):
        on_day = rows.slate_date.astype(str).eq(day)
        day_prices = _cached_prices(day, load_candidates)
        price_books.append(day_prices.assign(day=day))
        rows.loc[on_day, "decimal_price"] = attach_prices(rows[on_day], day_prices)
        rows.loc[on_day, "decimal_price_all"] = attach_prices(rows[on_day], day_prices, "all_books")
        if len(rows[on_day]):
            both = both_sides(rows[on_day])
            both["decimal_price"] = attach_prices(both, day_prices).to_numpy()
            both["decimal_price_all"] = attach_prices(both, day_prices, "all_books").to_numpy()
            ev_parts.append(both)
    models = {"sog": sog_model_key(), "points": f"NHL_POINTS_HGB_{current_points_identity()[:8]}"}
    out = OUT_ROOT / f"weekly_{args.as_of}"
    out.mkdir(parents=True, exist_ok=True)
    records.to_csv(out / "model_records.csv", index=False)
    seg = pd.concat([segments(rows, 1).assign(level="all"),
                     segments(two_sided_rows(rows), 1).assign(level="two_sided")], ignore_index=True)
    log = json.loads(LOG_JSON.read_text()) if LOG_JSON.is_file() else {}
    log, new, recurring = update_improvement_log(log, seg, args.as_of, models)
    LOG_JSON.write_text(json.dumps(log, indent=2) + "\n")
    LOG_MD.write_text(render_log(log))
    open_ids = [e["id"] for e in log["entries"] if e["status"].startswith("OPEN") or e["status"] in {"TESTING", "WATCH"}]
    log_note = (f"New this week: {', '.join(new) or 'none'}. Still flagged: {', '.join(recurring) or 'none'}. "
                f"Open or in test: {len(open_ids)}. Full log: `docs/nhl/model_improvement_log.md`.")
    from backend.nhl.model_evaluation_schedule import load_config, status as schedule_status
    nxt = schedule_status((date.fromisoformat(args.as_of) + timedelta(days=1)).isoformat(), load_config())
    schedule_note = (f"Schedule: automatic weekly build is {'on' if nxt['enabled'] else 'off'}; "
                     f"next report due {(date.fromisoformat(args.as_of) + timedelta(days=8)).isoformat()} "
                     f"(week ending {(date.fromisoformat(args.as_of) + timedelta(days=7)).isoformat()}).")
    pulse_failure = refresh_pulse(args.as_of)
    pulse_line = latest_pulse(args.as_of)
    if pulse_failure:
        pulse_line = f"{pulse_failure}; {pulse_line or 'no earlier revision'}"
    all_ev = pd.concat(ev_parts, ignore_index=True) if ev_parts else pd.DataFrame()
    ev_rows = all_ev[all_ev.slate_date.astype(str).isin(week)] if len(all_ev) else all_ev
    first_sog = min(current.get("sog") or [(date.fromisoformat(args.as_of) + timedelta(days=1)).isoformat()])
    rescored = sog_earlier_rows(first_sog)
    for day in sorted(set(rescored.slate_date)) if len(rescored) else []:
        on_day = rescored.slate_date.eq(day)
        day_prices = _cached_prices(day, load_candidates)
        price_books.append(day_prices[day_prices.lane.eq("sog")].assign(day=day))
        rescored.loc[on_day, "decimal_price"] = attach_prices(rescored[on_day], day_prices).to_numpy()
        rescored.loc[on_day, "decimal_price_all"] = attach_prices(rescored[on_day], day_prices, "all_books").to_numpy()
        rescored.loc[on_day, "market_books"] = market_books(rescored[on_day],
                                                            _cached_market_books(day, load_candidates).get("sog")).to_numpy()
    saves = [r for day in _days(SAVES_START, args.as_of) if len(r := saves_ev_rows(day, load_candidates))]
    saves = pd.concat(saves, ignore_index=True) if saves else pd.DataFrame(columns=["lane", "line"])
    weeks = weekly_grid(pd.concat([rescored, all_ev, saves.assign(line=SAVES_ALL_LINES)], ignore_index=True), args.as_of)
    weeks.to_csv(out / "ev_band_weeks.csv", index=False)
    keep = ["lane", "slate_date", "game_id", "player_id", "line", "selected_side", "p_side", "win", "decimal_price",
            "decimal_price_all", "market_books"]
    pd.concat([rescored, all_ev, saves], ignore_index=True).reindex(columns=keep).to_csv(out / "ev_rows.csv", index=False)
    rescored_weeks = {week_ending(d, args.as_of) for d in set(rescored.slate_date)} if len(rescored) else set()
    register = load_register()
    books = book_days(price_books, saves)
    WEEKS_DOC.write_text(render_weeks(weeks, args.as_of, rescored_weeks, register, books))
    if is_month_week(args.as_of):
        MONTH_DOC.write_text(render_month(weeks, args.as_of, rescored_weeks, register, books))
    placed = placed_wagers(week)
    report = render(args.as_of, week, records, rows, pulse_line, log_note, schedule_note,
                    shadow_rows=shadow_rows, current_starts=current_starts, ev_rows=ev_rows, placed=placed,
                    search_source=all_ev)
    seg.to_csv(out / "segments.csv", index=False)
    gap_table(pd.concat([rows, shadow_rows], ignore_index=True), week).to_csv(out / "gap_bands.csv", index=False)
    search_table(all_ev if len(all_ev) else rows, week).to_csv(out / "searches_vs_market.csv", index=False)
    week_search_table(all_ev if len(all_ev) else rows, week).to_csv(out / "searches_this_week.csv", index=False)
    doc = DOCS / f"weekly_model_evaluation_{args.as_of}.md"
    doc.write_text(report)
    (out / "summary.json").write_text(json.dumps({
        "as_of": args.as_of, "week": week, "doc": str(doc.relative_to(ROOT)),
        "summaries": {d: s.get("summary_identity") for d, s in summaries.items()},
        "quality": {lane: {"week": quality(rows[(rows.lane == lane) & rows.slate_date.isin(week)]),
                           "season": quality(rows[rows.lane == lane])} for lane in ("sog", "points")},
        "quality_two_sided": {lane: {"week": quality(two_sided_rows(rows[(rows.lane == lane) & rows.slate_date.isin(week)])),
                                     "season": quality(two_sided_rows(rows[rows.lane == lane]))}
                              for lane in ("sog", "points")},
        "two_sided_start": TWO_SIDED_START,
    }, indent=2) + "\n")
    print(f"NHL WEEKLY EVALUATION {args.as_of}: {doc.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
