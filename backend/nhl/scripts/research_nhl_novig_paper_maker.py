"""Paper-maker replay on Novig NHL markets (NHL Backlog P2.65; read-only research).

Operator 2026-11-22 ("yes build it"): what would a new maker have earned by resting orders at a
chosen price, filled only by the takers who actually traded, and scored on the settled result?

Inputs (saved by the P2.65 collector and the season backfill, under
``artifacts/operational/nhl/novig/``): ``trades/date=*/nhl_trades.csv.gz`` (TAKER rows: the side a
taker bought, price = cost/qty, qty = payout in dollars) and ``market_history/`` (line, settled
WIN/LOSS per outcome, event start).

Rules:
- Posting time T = start - ``--post-hours``; orders rest until start - ``--cancel-hours``.
- Reference fair at T: Novig no-vig from each side's last taker price before T (both sides
  required). Optional ``--model-rows`` CSV (market_id, p_over) prices Over/Under from a model.
- The maker rests both sides of each market at fair minus ``margin`` (buys Over at
  p_over - m and Under at 1 - p_over - m), ``--size`` dollars of payout per side.
- A resting Over at price p is filled by a taker buying Under at a price q with
  q > 1 - p (the taker paid more than our offer, so our better offer was ahead of the level
  they hit); equal prices are treated as behind the existing queue and do not fill. Fills take
  the taker's qty up to the remaining size. A taker who did not trade at the old price might
  have traded at ours; that is not counted, so fills are a floor.
- Fees: none charged (pregame straight trades; third-party fee guides, not confirmed).

    ./bin/python backend/nhl/scripts/research_nhl_novig_paper_maker.py [--post-hours 3] [--cancel-hours 0]
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl.scripts import collect_nhl_novig_books as books  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/novig_paper_maker"
LANES = {"POINTS": [0.5], "SHOTS_ON_GOAL": [1.5, 2.5], "SAVES": None}   # None = every strike


def outcomes(root: Path) -> pd.DataFrame:
    """One row per Over/Under outcome of a settled market in LANES, with its start time."""
    m = pd.read_csv(root / "market_history/markets.csv")
    e = pd.read_csv(root / "market_history/events.csv", usecols=["event_id", "starts_ts"])
    rows = [dict(market_id=r.market_id, event_id=r.event_id, market_type=r.market_type, strike=r.strike,
                 outcome_id=o["outcome_id"], side=str(o["name"]).split()[0], status=o["status"])
            for r in m.itertuples() for o in json.loads(r.outcomes)]
    o = pd.DataFrame(rows).merge(e, on="event_id")
    keep = o.market_type.map(lambda t: t in LANES) & o.side.isin(["Over", "Under"]) & o.status.isin(["WIN", "LOSS"])
    o = o[keep]
    o = o[[LANES[t] is None or s in LANES[t] for t, s in zip(o.market_type, o.strike)]]
    return o.groupby("market_id").filter(lambda g: len(g) == 2)


def taker_trades(root: Path, outcome_ids: set[str]) -> pd.DataFrame:
    parts = []
    for f in sorted((root / "trades").glob("date=*/nhl_trades.csv.gz")):
        t = pd.read_csv(f, usecols=["timestamp", "outcomeId", "cost", "qty", "side"])
        parts.append(t[(t.side == "TAKER") & t.outcomeId.isin(outcome_ids)])
    t = pd.concat(parts, ignore_index=True).rename(columns={"outcomeId": "outcome_id"})
    t["ts"] = pd.to_datetime(t.timestamp, format="ISO8601").astype("int64") // 10**6
    t["price"] = t.cost / t.qty
    return t[["outcome_id", "ts", "price", "qty"]].sort_values("ts", kind="stable")


def fill(offer_price: float, taker_prices: np.ndarray, taker_qty: np.ndarray, size: float) -> float:
    """Payout filled on a resting order that offers the taker side at ``offer_price``.

    ``taker_prices``/``taker_qty`` are the takers who bought that side while the order rested, in
    time order. Each taker who paid strictly more than the offer is filled by us first.
    """
    left = size
    for q, n in zip(taker_prices, taker_qty):
        if q > offer_price + 1e-9:
            take = min(left, n)
            left -= take
            if left <= 0:
                break
    return size - left


def replay(o: pd.DataFrame, t: pd.DataFrame, *, post_hours: float, cancel_hours: float, margins: list[float],
           size: float, model: pd.DataFrame | None = None) -> pd.DataFrame:
    wide = o.pivot_table(index=["market_id", "market_type", "strike", "starts_ts"], columns="side",
                         values=["outcome_id", "status"], aggfunc="first").reset_index()
    wide.columns = ["_".join(c).strip("_") for c in wide.columns]
    t = t.merge(o[["outcome_id", "market_id", "side"]], on="outcome_id")
    groups = dict(tuple(t.groupby("market_id")))
    p_model = dict(zip(model.market_id, model.p_over)) if model is not None else {}
    rows = []
    for w in wide.itertuples(index=False):
        g = groups.get(w.market_id)
        if g is None:
            continue
        post, cancel = w.starts_ts - post_hours * 3600_000, w.starts_ts - cancel_hours * 3600_000
        before = g[g.ts < post]
        last = before.groupby("side").price.last()
        if not {"Over", "Under"} <= set(last.index):
            continue
        fair = last["Over"] / (last["Over"] + last["Under"])
        if model is not None:
            if w.market_id not in p_model:
                continue
            fair = float(p_model[w.market_id])
        during = g[(g.ts >= post) & (g.ts < cancel)]
        win_over = int(w.status_Over == "WIN")
        for m in margins:
            for side, p, opp in (("Over", fair - m, "Under"), ("Under", 1 - fair - m, "Over")):
                if not 0.01 <= p <= 0.99:
                    continue
                hit = during[during.side == opp]
                filled = fill(1 - p, hit.price.to_numpy(), hit.qty.to_numpy(), size)
                won = win_over if side == "Over" else 1 - win_over
                rows.append(dict(market_id=w.market_id, market_type=w.market_type, strike=w.strike, starts_ts=w.starts_ts,
                                 margin=m, side=side, fair_over=fair, maker_price=p, filled=filled,
                                 stake=filled * p, payout=filled * won, won=won))
    return pd.DataFrame(rows)


def summarize(r: pd.DataFrame, size: float) -> pd.DataFrame:
    r = r.assign(lane=np.where(r.market_type == "SAVES", "SAVES", r.market_type + " " + r.strike.astype(str)))
    def s(x):
        f = x[x.filled > 0]
        pm = f.assign(p=f.payout - f.stake).groupby("market_id").p.sum()
        stake = f.stake.sum()
        return pd.Series({"orders": len(x), "fill_rate": len(f) / len(x), "avg_fill_share": x.filled.sum() / (size * len(x)),
                          "stake": stake, "profit": f.payout.sum() - stake, "roi": (f.payout.sum() - stake) / stake if stake else np.nan,
                          "se_roi": pm.std() * np.sqrt(len(pm)) / stake if stake and len(pm) > 1 else np.nan,
                          "filled_won": (f.won * f.filled).sum() / f.filled.sum() if len(f) else np.nan,
                          "avg_price": stake / f.filled.sum() if len(f) else np.nan})
    by_side = r.groupby(["lane", "margin", "side"]).apply(s).reset_index()
    pooled = r.groupby(["lane", "margin"]).apply(s).reset_index().assign(side="both")
    total = r.groupby("margin").apply(s).reset_index().assign(lane="ALL", side="both")
    return pd.concat([by_side, pooled, total], ignore_index=True)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--root", type=Path, default=books.OUT)
    ap.add_argument("--post-hours", type=float, default=3.0)
    ap.add_argument("--cancel-hours", type=float, default=0.0)
    ap.add_argument("--margins", default="0,0.01,0.02,0.03")
    ap.add_argument("--size", type=float, default=100.0, help="payout dollars per resting order")
    ap.add_argument("--model-rows", type=Path, default=None, help="CSV with market_id, p_over (model-priced fair)")
    ap.add_argument("--label", default="novig_fair")
    ap.add_argument("--out", type=Path, default=OUT / date.today().isoformat())
    a = ap.parse_args()
    o = outcomes(a.root)
    t = taker_trades(a.root, set(o.outcome_id))
    model = pd.read_csv(a.model_rows) if a.model_rows else None
    r = replay(o, t, post_hours=a.post_hours, cancel_hours=a.cancel_hours,
               margins=[float(x) for x in a.margins.split(",")], size=a.size, model=model)
    a.out.mkdir(parents=True, exist_ok=True)
    tag = f"{a.label}_post{a.post_hours:g}h_cancel{a.cancel_hours:g}h"
    r.to_csv(a.out / f"orders_{tag}.csv.gz", index=False)
    s = summarize(r, a.size)
    s.to_csv(a.out / f"summary_{tag}.csv", index=False)
    pd.set_option("display.width", 220)
    print(f"NOVIG_PAPER_MAKER {tag}: {r.market_id.nunique()} markets")
    print(s[s.side == "both"].round(3).to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
