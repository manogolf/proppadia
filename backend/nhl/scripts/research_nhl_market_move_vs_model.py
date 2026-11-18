#!/usr/bin/env python3
"""Does the market's morning-to-afternoon move predict how the model's plays do? (NHL Backlog P2.62)

Research only, read-only (operator 2026-11-18: "run the test"). P2.28 measured how prices
move through the day; this asks whether the direction of the move, relative to the model's
side, tells winners from losers. Hypothesis: when a play's edge grows during the day, the
market usually moved away from the model on news the morning model did not see, so those
plays should lose against their price; when the market moves toward the model, the model saw
it first.

Model rows, quotes, books and search filters are those of
`research_nhl_qualified_plays_vs_market` (SOG `NHL_SOG_COUNT_HGB_V2` 2026-10-25..11-14; Points
c940ae2f 2026-11-01..11-14). Morning = observations up to 06:30 PT (the 05:45 run); afternoon
= up to 1 PM PT (when the operator bets). The play is priced at the best of the operator's
books at 1 PM and qualified on that price.

Move, in implied-probability points on the model's side (positive = toward the model, the
side got more expensive):
  all priced  : best price at the operator's books, 1 PM minus morning.
  two-sided   : median no-vig of every book quoting both sides (pairs summing above
                two_sided_lines.HOLD_CAP are exchange placeholders and dropped), 1 PM minus
                morning; at least two books both times.
Groups: toward (>= +1 point), flat, away (<= -1 point). Per group: plays, win rate, mean price
implied, ROI per 1 unit at the 1 PM price.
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
from backend.nhl.scripts import research_nhl_qualified_plays_vs_market as qv  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/market_move_vs_model_2026-11-18"
KEYS = ["game_date", "market", "who", "line", "side"]
MOVE = 0.01


def snapshot(market_time: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Best price at the operator's books per side, and no-vig median per line."""
    q = qv.quotes(market_time)
    mine = q[q.bookmaker.isin(qv.MY_BOOKS)].assign(decimal=lambda x: qv.dec(x.price))
    best = (mine.sort_values("decimal").groupby(["game_date", "market", "who", "point", "outcome"]).tail(1)
            .rename(columns={"point": "line", "outcome": "side"})[KEYS + ["decimal"]])
    two = q.pivot_table(index=["game_date", "market", "who", "point", "bookmaker"], columns="outcome",
                        values="price", aggfunc="last").dropna().reset_index()
    io, iu = 1 / qv.dec(two.Over), 1 / qv.dec(two.Under)
    two = two.assign(p_over=io / (io + iu))[io + iu <= two_sided_lines.HOLD_CAP]
    fair = (two.groupby(["game_date", "market", "who", "point"])
            .agg(mkt_over=("p_over", "median"), n_books=("bookmaker", "nunique")).reset_index()
            .rename(columns={"point": "line"}))
    return best, fair


def build() -> pd.DataFrame:
    m = qv.model_rows()
    m["who"] = m.player_id.map(qv.names()).map(qv.norm)
    m["market"] = m.lane.map(qv.MARKETS)
    (b_am, f_am), (b_pm, f_pm) = snapshot("morning"), snapshot("1pm")
    m = m.merge(b_pm, on=KEYS).merge(b_am.rename(columns={"decimal": "decimal_am"}), on=KEYS)
    on = ["game_date", "market", "who", "line"]
    m = m.merge(f_pm, on=on, how="left").merge(f_am.rename(columns={"mkt_over": "mkt_over_am", "n_books": "n_books_am"}),
                                              on=on, how="left")
    over = m.side.eq("Over")
    m["mkt_p"] = np.where(over, m.mkt_over, 1 - m.mkt_over)
    m["mkt_p_am"] = np.where(over, m.mkt_over_am, 1 - m.mkt_over_am)
    m["implied"], m["implied_am"] = 1 / m.decimal, 1 / m.decimal_am
    m["edge"], m["edge_am"] = m.model_p - m.implied, m.model_p - m.implied_am
    m["profit"] = np.where(m.won, m.decimal - 1, -1.0)
    m["price_move"] = m.implied - m.implied_am
    m["market_move"] = m.mkt_p - m.mkt_p_am
    m["two_sided"] = m.n_books.ge(2) & m.n_books_am.ge(2)
    m["qualified"] = False
    for (lane, line, side), (lo, hi, plo, phi) in qv.FILTERS.items():
        k = m.lane.eq(lane) & m.line.eq(line) & m.side.eq(side)
        m.loc[k, "qualified"] = m.loc[k].edge.between(lo, hi) & m.loc[k].model_p.between(plo, phi)
    return m


def group(move: pd.Series) -> pd.Series:
    return pd.Series(np.select([move >= MOVE, move <= -MOVE], ["toward", "away"], "flat"), index=move.index)


def summ(g: pd.DataFrame) -> pd.Series:
    return pd.Series({"plays": len(g), "win_pct": 100 * g.won.mean(), "price_pct": 100 * g.implied.mean(),
                      "win_minus_price": 100 * (g.won.mean() - g.implied.mean()),
                      "roi_pct": 100 * g.profit.mean(), "units": g.profit.sum(),
                      "mean_move_pts": 100 * g.move.mean()})


def tables(m: pd.DataFrame) -> pd.DataFrame:
    out = []
    for level, d, col in (("all priced", m, "price_move"), ("two-sided", m[m.two_sided], "market_move")):
        d = d.assign(move=d[col], group=group(d[col]))
        for subset, s in (("searches", d[d.qualified]), ("every positive edge", d[d.edge > 0])):
            for keys, g in s.groupby(["lane", "group"]):
                out.append({"level": level, "subset": subset, "lane": keys[0], "group": keys[1], **summ(g)})
            for grp, g in s.groupby("group"):
                out.append({"level": level, "subset": subset, "lane": "both", "group": grp, **summ(g)})
    return pd.DataFrame(out)


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    m = build()
    m.to_csv(OUT / "priced_rows.csv.gz", index=False)
    t = tables(m)
    t.round(3).to_csv(OUT / "move_groups.csv", index=False)
    summary = {"rows": int(len(m)), "slates": m.groupby("lane").game_date.nunique().to_dict(),
               "move_threshold_pts": 100 * MOVE, "hold_cap": two_sided_lines.HOLD_CAP}
    (OUT / "summary.json").write_text(json.dumps(summary, indent=1) + "\n")
    pd.set_option("display.width", 250)
    print(json.dumps(summary))
    print(t.round(1).to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
