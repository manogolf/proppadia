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
- Rebalancing (``--shifts``, operator 2026-11-23 "test the rebalancing idea"): takers on both sides
  are replayed in time order and the maker moves its line after each fill, as a book does: a fill
  on the Over bid (a taker bought Under) lowers fair by ``shift`` x (filled / size), so the next Over
  bid is lower and the Under bid higher, and the reverse for an Under fill. Shift 0 is the static
  replay. Sizes are not refilled.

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
from backend.nhl.novig_paper_maker import fill  # noqa: E402,F401  shared fill rule (daily ledger and replay)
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


def replay_rebalanced(o: pd.DataFrame, t: pd.DataFrame, *, post_hours: float, cancel_hours: float, margin: float,
                      size: float, shift: float) -> pd.DataFrame:
    """Both sides rest from T; after each fill the line moves ``shift`` (probability) per full size filled."""
    wide = o.pivot_table(index=["market_id", "market_type", "strike", "starts_ts"], columns="side",
                         values=["outcome_id", "status"], aggfunc="first").reset_index()
    wide.columns = ["_".join(c).strip("_") for c in wide.columns]
    t = t.merge(o[["outcome_id", "market_id", "side"]], on="outcome_id")
    groups = dict(tuple(t.groupby("market_id")))
    rows = []
    for w in wide.itertuples(index=False):
        g = groups.get(w.market_id)
        if g is None:
            continue
        post, cancel = w.starts_ts - post_hours * 3600_000, w.starts_ts - cancel_hours * 3600_000
        last = g[g.ts < post].groupby("side").price.last()
        if not {"Over", "Under"} <= set(last.index):
            continue
        fair0 = fair = last["Over"] / (last["Over"] + last["Under"])
        left = {"Over": size, "Under": size}
        filled = {"Over": 0.0, "Under": 0.0}
        stake = {"Over": 0.0, "Under": 0.0}
        during = g[(g.ts >= post) & (g.ts < cancel)]
        for taker_side, q, n in zip(during.side.to_numpy(), during.price.to_numpy(), during.qty.to_numpy()):
            mine = "Over" if taker_side == "Under" else "Under"        # the bid this taker can hit
            p = fair - margin if mine == "Over" else 1 - fair - margin
            if left[mine] <= 0 or not 0.01 <= p <= 0.99 or not q > 1 - p + 1e-9:
                continue
            amt = min(left[mine], n)
            left[mine] -= amt
            filled[mine] += amt
            stake[mine] += amt * p
            move = shift * amt / size
            fair = min(0.98, max(0.02, fair - move if mine == "Over" else fair + move))
        win_over = int(w.status_Over == "WIN")
        for side in ("Over", "Under"):
            won = win_over if side == "Over" else 1 - win_over
            f = filled[side]
            rows.append(dict(market_id=w.market_id, market_type=w.market_type, strike=w.strike, starts_ts=w.starts_ts,
                             margin=margin, shift=shift, side=side, fair_over=fair0, fair_over_end=fair,
                             maker_price=stake[side] / f if f else (fair0 - margin if side == "Over" else 1 - fair0 - margin),
                             filled=f, stake=stake[side], payout=f * won, won=won))
    return pd.DataFrame(rows)


def matched(r: pd.DataFrame) -> pd.DataFrame:
    """Share of filled dollars matched by a fill on the other side of the same market."""
    w = r.pivot_table(index=["market_id", "shift", "margin"], columns="side", values="filled", aggfunc="sum").fillna(0)
    w = w[(w.Over + w.Under) > 0]
    g = w.assign(m=2 * np.minimum(w.Over, w.Under), tot=w.Over + w.Under).groupby(["shift", "margin"])
    return pd.DataFrame({"markets_filled": g.size(), "both_sides_share": g.apply(lambda x: ((x.Over > 0) & (x.Under > 0)).mean()),
                         "matched_share": g.m.sum() / g.tot.sum()}).reset_index()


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
    ap.add_argument("--shifts", default=None, help="comma list of line moves per full fill, e.g. 0,0.01,0.02 (rebalancing)")
    ap.add_argument("--out", type=Path, default=OUT / date.today().isoformat())
    a = ap.parse_args()
    o = outcomes(a.root)
    t = taker_trades(a.root, set(o.outcome_id))
    model = pd.read_csv(a.model_rows) if a.model_rows else None
    if a.shifts:
        parts = [replay_rebalanced(o, t, post_hours=a.post_hours, cancel_hours=a.cancel_hours, margin=float(m),
                                   size=a.size, shift=float(k))
                 for k in a.shifts.split(",") for m in a.margins.split(",")]
        r = pd.concat(parts, ignore_index=True)
        a.out.mkdir(parents=True, exist_ok=True)
        tag = f"{a.label}_rebalance_post{a.post_hours:g}h_cancel{a.cancel_hours:g}h"
        r.to_csv(a.out / f"orders_{tag}.csv.gz", index=False)
        s = pd.concat([summarize(x.drop(columns="shift"), a.size).assign(shift=k) for k, x in r.groupby("shift")],
                      ignore_index=True).merge(matched(r).assign(lane="ALL", side="both"), how="left",
                                               on=["shift", "margin", "lane", "side"])
        s.to_csv(a.out / f"summary_{tag}.csv", index=False)
        pd.set_option("display.width", 240)
        print(f"NOVIG_PAPER_MAKER {tag}: {r.market_id.nunique()} markets")
        print(s[s.side == "both"].round(3).to_string(index=False))
        return 0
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
