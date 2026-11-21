#!/usr/bin/env python3
"""Pre-registered wager filters for the adopted strikeout blend (MLB 2027 off-season, 2026-11-21).

Research only, read-only. Operator 2026-11-21: "when active remove bad wagers and you're now better
than market"; then "agreed with order. proceed" (filters first, then the live scoring path). Filters are
fixed here BEFORE grading and tested walk-forward: discovery 2025, confirmation 2026 (the blend's
walk-forward probabilities exist for 2025 and 2026; `research_mlb_strikeout_blend_test.py`, primary
shrink form, regular starts only). Earlier diagnostics pooled 2024-26 by month and history, so the
candidates below are drawn from rules already used elsewhere (the NHL watch, transactions, role),
not from searching 2026.

Candidate exclusions (all known before the game):
  F1 injured-list return within 30 days      F2 call-up or selection within 30 days
  F3 recent relief role (start share of last 10 appearances < 0.8)
  F4 short last outing (under 70 pitches)    F5 fewer than 3 earlier starts this season
  F6 thin market (main line from fewer than 4 books)
  F7 extreme line (3.5 or lower, 7.5 or higher)

Keep rule (fixed now): a filter is ADOPTED only if, in BOTH 2025 and 2026, the excluded starts have the
blend no better than the market (blend minus market >= 0 log loss) and removing them lowers the kept
set's blend-minus-market. Otherwise it is rejected. Reported for each: excluded share, blend minus
market on excluded and kept starts, and W/L of the blend's side (lean 2+ points, half-point lines)
with the best two-sided price's break-even.
"""
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
_spec = importlib.util.spec_from_file_location("bt", ROOT / "backend/mlb/scripts/research_mlb_strikeout_blend_test.py")
bt = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bt)
k = bt.k
OUT = k.OUT / "wager_filters"
FILTERS = {
    "F1 injured-list return within 30 days": lambda g: g.days_since_il_return.le(30),
    "F2 call-up within 30 days": lambda g: g.days_since_callup.le(30),
    "F3 recent relief role": lambda g: g.start_share_l10.lt(0.8),
    "F4 short last outing (<70 pitches)": lambda g: g.pitches_last_app.lt(70),
    "F5 fewer than 3 earlier starts": lambda g: g.starts_season.lt(3),
    "F6 thin market (<4 books)": lambda g: g.books.lt(4),
    "F7 extreme line": lambda g: g.point.le(3.5) | g.point.ge(7.5),
}


def blend_vs_market(g) -> float | None:
    if g.empty:
        return None
    y = g.y.to_numpy()
    return round(1e3 * float((k.log_loss(g.p_shrink_reg, y) - k.log_loss(g.market_p_over, y)).mean()), 2)


def wl(g) -> dict:
    x = g[((g.point % 1) == 0.5) & (g.p_shrink_reg - g.market_p_over).abs().ge(0.02)]
    if x.empty:
        return {"plays": 0}
    over = x.p_shrink_reg > x.market_p_over
    won = np.where(over, x.y == 1, x.y == 0)
    price = np.where(over, x.best_over, x.best_under)
    ok = ~np.isnan(price)
    return {"plays": int(len(x)), "won": round(float(won.mean()), 4), "break_even": round(float(np.nanmean(1 / price[ok])), 4) if ok.any() else None}


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    r = pd.read_csv(k.OUT / "blend_test/rows.csv.gz", parse_dates=["game_date"])
    r = r[r.season.isin([2025, 2026])].copy()
    st = pd.read_csv(k.OUT / "starts.csv.gz", usecols=["game_pk", "pitcher", "days_since_il_return", "days_since_callup", "start_share_l10",
                                                       "pitches_last_app", "starts_season"])
    r = r.merge(st, on=["game_pk", "pitcher"], how="left")   # rows already carry the main line's books and name key
    q = bt.quotes()
    b = q.groupby(["game_date", "who", "point"]).agg(best_over=("Over", "max"), best_under=("Under", "max")).reset_index()
    r["gd"] = r.game_date.dt.normalize()
    r = r.merge(b.rename(columns={"game_date": "gd"}), on=["gd", "who", "point"], how="left")
    res = {"filters": [], "base": {}}
    for s in (2025, 2026):
        g = r[r.season.eq(s)]
        res["base"][s] = {"rows": int(len(g)), "blend_minus_market_x1000": blend_vs_market(g), "wl_lean2": wl(g)}
        print(s, "all regular starts", res["base"][s], flush=True)
    kept_mask = pd.Series(False, index=r.index)
    for name, f in FILTERS.items():
        row = {"filter": name}
        passes = True
        for s in (2025, 2026):
            g = r[r.season.eq(s)]
            ex = f(g).fillna(False)
            e, kp = blend_vs_market(g[ex]), blend_vs_market(g[~ex])
            base = res["base"][s]["blend_minus_market_x1000"]
            row[str(s)] = {"excluded_share": round(float(ex.mean()), 3), "excluded": int(ex.sum()), "blend_minus_market_excluded": e,
                           "blend_minus_market_kept": kp, "kept_change_vs_all": round(kp - base, 2) if kp is not None else None,
                           "wl_lean2_excluded": wl(g[ex]), "wl_lean2_kept": wl(g[~ex])}
            passes &= (e is not None and e >= 0 and kp is not None and kp < base)
        row["adopted"] = bool(passes)
        res["filters"].append(row)
        if passes:
            kept_mask |= f(r).fillna(False)
        a, c = row["2025"], row["2026"]
        print(f"{name:<40} 2025 excl {a['excluded']:4d} ({a['excluded_share']:.1%}) excl {a['blend_minus_market_excluded']} kept chg {a['kept_change_vs_all']} | "
              f"2026 excl {c['excluded']:4d} ({c['excluded_share']:.1%}) excl {c['blend_minus_market_excluded']} kept chg {c['kept_change_vs_all']} | "
              f"{'ADOPTED' if passes else 'rejected'}", flush=True)
    # combined adopted filters
    for s in (2025, 2026):
        g = r[r.season.eq(s)]
        kp = g[~kept_mask[g.index]]
        res.setdefault("combined", {})[s] = {"kept": int(len(kp)), "blend_minus_market_x1000": blend_vs_market(kp), "wl_lean2": wl(kp)}
        print(s, "after adopted filters", res["combined"][s], flush=True)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
