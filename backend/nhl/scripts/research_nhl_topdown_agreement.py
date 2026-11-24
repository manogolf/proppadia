#!/usr/bin/env python3
"""Top-down price edge and model agreement, NHL props (NHL Backlog P2.66; groups pre-registered 2026-11-24).

Research only, read-only. Operator 2026-11-24: reach parity with the market win rate, then evaluate the
differences for edge; the model is also an agreement check that bolsters confidence; top-down = a book
price better than the sharp consensus. Groups and reading rule are fixed in the backlog (commit
8afaf2bb, before this script ran).

Plays priced by `research_nhl_qualified_plays_vs_market.price_plays` (best of BetOnline, Novig, Kalshi,
Pinnacle at the last observation by 1 PM PT and 30+ minutes before the start; market fair = median
no-vig of the other books, 2+, placeholder pairs above `two_sided_lines.HOLD_CAP` dropped).

  Window A  current production per slate, 2026-11-16..11-23: SOG V2, Points 2f0824cf (the weekly
            evaluation's cached graded rows: each slate's own production probabilities)
  Window B  SOG V2 rescored 2026-10-25..11-14 (P2.51 live rows), reported separately

  price edge  market fair x decimal - 1:  PRICE EDGE >= +2%, THIN 0..2%, NONE < 0
  agreement   model x decimal - 1:        AGREE >= +2%, MIXED 0..2%, DISAGREE < 0
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import two_sided_lines  # noqa: E402
from backend.nhl.scripts import build_nhl_weekly_model_evaluation as weekly  # noqa: E402
from backend.nhl.scripts import research_nhl_qualified_plays_vs_market as qv  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/topdown_agreement_2026-11-24"
A_START, A_END = "2026-11-16", "2026-11-23"
TRADED = {("sog", 1.5), ("points", 0.5)}
LANE_LINES = {"sog": (1.5, 2.5, 3.5), "points": (0.5, 1.5)}


def window_a() -> pd.DataFrame:
    """Each slate's production probabilities and outcomes (graded rows only)."""
    parts = []
    for day in weekly._days(A_START, A_END):
        s = weekly._summary(day)
        if not s:
            continue
        for lane in ("sog", "points"):
            r = weekly._cached_rows(lane, day, s["summary_identity"])
            r = r[r.line.isin(LANE_LINES[lane]) & r.grading_state.isin(["WIN", "LOSS"])]
            if r.empty:
                continue
            over_won = (r.selected_side.str.upper().eq("OVER") == r.grading_state.eq("WIN"))
            for side in ("Over", "Under"):
                parts.append(pd.DataFrame({"lane": lane, "game_id": r.game_id.astype("int64"), "player_id": r.player_id.astype("int64"),
                                           "game_date": day, "line": r.line.astype(float), "side": side,
                                           "model_p": r.p_over if side == "Over" else 1 - r.p_over,
                                           "won": over_won if side == "Over" else ~over_won}))
    return pd.concat(parts, ignore_index=True)


def window_b() -> pd.DataFrame:
    m = qv.model_rows()
    return m[m.lane.eq("sog")].copy()


def groups(m: pd.DataFrame) -> pd.DataFrame:
    m = m.copy()
    m["price_edge"] = np.select([m.mkt_ev >= 0.02, m.mkt_ev >= 0], ["PRICE EDGE", "THIN"], "NONE")
    m["agreement"] = np.select([m.model_ev >= 0.02, m.model_ev >= 0], ["AGREE", "MIXED"], "DISAGREE")
    m["traded"] = [(l, x) in TRADED for l, x in zip(m.lane, m.line)]
    return m


def summ(g: pd.DataFrame, slates: int) -> pd.Series:
    n = len(g)
    se = np.sqrt((g.mkt_p * (1 - g.mkt_p)).sum()) / n if n else np.nan
    return pd.Series({"plays": n, "per_slate": n / slates if slates else np.nan, "won_pct": 100 * g.won.mean(),
                      "price_pct": 100 * g.implied.mean(), "market_pct": 100 * g.mkt_p.mean(), "model_pct": 100 * g.model_p.mean(),
                      "roi_pct": 100 * g.profit.mean(), "z_vs_market": (g.won.mean() - g.mkt_p.mean()) / se if n else np.nan})


def tables(m: pd.DataFrame) -> dict[str, pd.DataFrame]:
    slates = m.game_date.nunique()
    out = {}
    for level, x in (("all priced", m), ("own book two-sided", m[m.own_book_two_sided])):
        cells = x.groupby(["price_edge", "agreement"])[list(x.columns)].apply(lambda g: summ(g, slates))
        traded = x[x.traded].groupby(["lane", "line", "side", "price_edge", "agreement"])[list(x.columns)].apply(lambda g: summ(g, slates))
        other = x[~x.traded].groupby(["lane", "line", "side", "price_edge", "agreement"])[list(x.columns)].apply(lambda g: summ(g, slates))
        out[f"{level}: cells"] = cells.round(2)
        out[f"{level}: traded lines"] = traded.round(2)
        out[f"{level}: other lines"] = other.round(2)
    return out


def parity(m: pd.DataFrame) -> pd.DataFrame:
    """Win rate of the side each favors, one row per player-line (from the Over rows)."""
    o = m[m.side.eq("Over")].drop_duplicates(["lane", "game_id", "player_id", "line"]).copy()
    o["model_side_won"] = np.where(o.model_p >= 0.5, o.won, ~o.won)
    o["market_side_won"] = np.where(o.mkt_p >= 0.5, o.won, ~o.won)
    o["same_side"] = (o.model_p >= 0.5) == (o.mkt_p >= 0.5)
    rows = []
    for (lane, line), g in o.groupby(["lane", "line"]):
        d = g[~g.same_side]
        rows.append({"lane": lane, "line": line, "player_lines": len(g), "model_side_won_pct": 100 * g.model_side_won.mean(),
                     "market_side_won_pct": 100 * g.market_side_won.mean(), "same_side_pct": 100 * g.same_side.mean(),
                     "disagree_n": len(d), "model_side_won_when_disagree_pct": 100 * d.model_side_won.mean() if len(d) else np.nan})
    return pd.DataFrame(rows).round(2)


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    q = qv.quotes("1pm")
    pd.set_option("display.width", 250)
    summary = {}
    for name, rows in (("A_production_2026-11-16_11-23", window_a()), ("B_sog_v2_rescored_2026-10-25_11-14", window_b())):
        m = groups(qv.price_plays(rows, q, hold_cap=two_sided_lines.HOLD_CAP))
        m.to_csv(OUT / f"priced_rows_{name}.csv.gz", index=False)
        t = tables(m)
        p = parity(m)
        p.to_csv(OUT / f"parity_{name}.csv", index=False)
        for k, v in t.items():
            v.to_csv(OUT / f"{name}__{k.replace(': ', '_').replace(' ', '_')}.csv")
        summary[name] = {"priced_plays": int(len(m)), "slates": int(m.game_date.nunique()),
                         "by_lane": m.groupby("lane").size().to_dict()}
        print("=====", name, json.dumps(summary[name]))
        print(p.to_string(index=False))
        for k in ("all priced: cells", "all priced: traded lines", "own book two-sided: cells"):
            print("--", k); print(t[k].to_string())
    (OUT / "summary.json").write_text(json.dumps(summary, indent=1) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
