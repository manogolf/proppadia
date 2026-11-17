#!/usr/bin/env python3
"""SOG 1.5 win/loss by edge band at the operator's books (NHL Backlog P2.61 follow-on, 2026-11-17).

Research only, read-only (operator: "Yes, run it"). Do smaller edges than the 6-point Over 1.5
search still win? Production V2's predictions 2026-10-25..11-14 (P2.51 live_rows.csv), priced at
the best of BetOnline / Novig / Kalshi / Pinnacle from the quotes `research_nhl_qualified_plays_vs_market`
uses (1 PM PT and morning 06:30 PT). Edge = model P minus the play price's implied probability
(as 8rain shows it). Model P kept within the search's fair window (57.1-83.3% Over, 57.1-75% Under).

Two levels (executable-line W/L convention): every priced play, then two-sided lines only: at least
two other books quoting both sides, where a book's pair counts only if its two implied
probabilities sum to 1.15 or less (an exchange's extreme resting order on one side is a side not
offered, P2.61). Per band: plays, wins, win rate, mean model P, mean price implied P, mean
market no-vig P (two-sided), profit per 1 unit.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl.scripts import research_nhl_qualified_plays_vs_market as qv  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/sog_edge_band_wl_2026-11-17"
HOLD_CAP = 1.15
BANDS = [-1, 0, 0.02, 0.04, 0.06, 0.08, 0.10, 1]
LABELS = ["<0", "0-2", "2-4", "4-6", "6-8", "8-10", "10+"]
WINDOWS = {"Over": (0.5714, 0.8333), "Under": (0.5714, 0.75)}


def priced(market_time: str) -> pd.DataFrame:
    q = qv.quotes(market_time)
    q = q[q.market.eq(qv.MARKETS["sog"])]
    two = q.pivot_table(index=["game_date", "market", "who", "point", "bookmaker"], columns="outcome",
                        values="price", aggfunc="last").dropna().reset_index()
    io, iu = 1 / qv.dec(two.Over), 1 / qv.dec(two.Under)
    two["p_over"], two["pair_sum"] = io / (io + iu), io + iu
    two = two[two.pair_sum <= HOLD_CAP]
    side_q = q[q.bookmaker.isin(qv.MY_BOOKS)].assign(decimal=lambda x: qv.dec(x.price))
    best = side_q.sort_values("decimal").groupby(["game_date", "who", "point", "outcome"]).tail(1)
    m = qv.model_rows()
    m = m[m.lane.eq("sog") & m.line.eq(1.5)].copy()
    m["who"] = m.player_id.map(qv.names()).map(qv.norm)
    m = m.merge(best[["game_date", "who", "point", "outcome", "decimal", "bookmaker"]]
                .rename(columns={"point": "line", "outcome": "side"}), on=["game_date", "who", "line", "side"])
    fair = []
    for r in m[["game_date", "who", "line", "bookmaker"]].drop_duplicates().itertuples(index=False):
        x = two[(two.game_date == r.game_date) & (two.who == r.who) & (two.point == r.line) & (two.bookmaker != r.bookmaker)]
        fair.append((*r, x.p_over.median() if len(x) else np.nan, x.bookmaker.nunique()))
    m = m.merge(pd.DataFrame(fair, columns=["game_date", "who", "line", "bookmaker", "mkt_over", "n_books"]),
                on=["game_date", "who", "line", "bookmaker"])
    m["mkt_p"] = np.where(m.side == "Over", m.mkt_over, 1 - m.mkt_over)
    m["implied"] = 1 / m.decimal
    m["edge"] = m.model_p - m.implied
    m["profit"] = np.where(m.won, m.decimal - 1, -1.0)
    lo, hi = m.side.map(lambda s: WINDOWS[s][0]), m.side.map(lambda s: WINDOWS[s][1])
    return m[m.model_p.between(lo, hi)].assign(band=pd.cut(m.edge, BANDS, labels=LABELS))


def table(m: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for level, g0 in (("all priced", m), ("two-sided", m[m.n_books >= 2])):
        for (side, band), g in g0.groupby(["side", "band"], observed=True):
            rows.append({"level": level, "side": side, "edge": str(band), "plays": len(g), "wins": int(g.won.sum()),
                         "win_rate": g.won.mean(), "model_p": g.model_p.mean(), "price_p": g.implied.mean(),
                         "market_p": g.mkt_p.mean(), "profit_per_unit": g.profit.mean(),
                         "se_win": float(np.sqrt(g.implied.mean() * (1 - g.implied.mean()) / len(g)))})
    return pd.DataFrame(rows)


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    summary = {}
    pd.set_option("display.width", 250)
    for t in ("1pm", "morning"):
        m = priced(t)
        m.to_csv(OUT / f"priced_{t}.csv.gz", index=False)
        tab = table(m)
        tab.round(4).to_csv(OUT / f"edge_bands_{t}.csv", index=False)
        summary[t] = {"plays": int(len(m)), "slates": int(m.game_date.nunique()),
                      "first": str(m.game_date.min()), "last": str(m.game_date.max())}
        print(t, summary[t]); print(tab.round(3).to_string(index=False))
    (OUT / "summary.json").write_text(json.dumps({"hold_cap": HOLD_CAP, **summary}, indent=1) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
