#!/usr/bin/env python3
"""Walk-forward model-market blend for starter hits allowed (MLB 2027 off-season, 2026-11-21).

Research only, read-only. Operator 2026-11-21: "Run the hits blend" -- a test, as for strikeouts
(`research_mlb_strikeout_blend_test.py`); nothing is adopted. Model: the hits model with the
league-relative hit-rate target and calendar inputs (`research_mlb_pitcher_hits_level_fix.py`,
"relative + calendar"), each season fitted on 2022 to the season before only. The hits diagnosis found
its hit-rate departures from the market right about 26% of the way and the model and market carrying
about equal information together.

Blend (logit scale): logit p = logit market + w x (logit model - logit market), w fitted only on
earlier seasons' main lines (2025 <- 2024, 2026 <- 2024-25); fitted on every main line (primary) or on
regular starts only (the books post an outs line). Graded on main hits-allowed lines, all starts and
regular starts. W/L of the blend's side by lean size at three levels: all; best two-sided price
across books (break-even shown); BetOnline two-sided.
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


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / "backend/mlb/scripts" / rel)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


lf = _load("lf", "research_mlb_pitcher_hits_level_fix.py")
bt = _load("bt", "research_mlb_strikeout_blend_test.py")
ws = _load("ws", "research_mlb_strikeout_workload_split.py")
hm, k = lf.hm, lf.k
OUT = hm.OUT / "blend"


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    starts, rows, _ = lf.build()
    ok = starts.k_bf_shrunk.notna() & starts.hits.notna()
    feats = hm.BASE + hm.HIT + lf.CAL
    for s in (2024, 2025, 2026):
        parts_ = lf.fit_relative(starts[ok & starts.season.between(2022, s - 1)], feats, hm.SETTINGS[lf.CHOSEN])
        m = rows.season.eq(s)
        rows.loc[m, "p_model"] = lf.p_over_relative(rows[m], parts_, feats)[0]
    ol = ws.main_lines(k.market_rows("pitcher_outs"))[["game_date", "pitcher"]].assign(regular=True)
    ol["game_date"] = pd.to_datetime(ol.game_date)
    rows = rows.merge(ol, on=["game_date", "pitcher"], how="left").fillna({"regular": False})
    res = {"fits": [], "grades": [], "wl": []}
    for fitset in ("every main line", "regular starts"):
        col = "p_blend_all" if fitset == "every main line" else "p_blend_reg"
        rows[col] = np.nan
        for s in (2025, 2026):
            tr = rows[rows.season.between(2024, s - 1)]
            if fitset == "regular starts":
                tr = tr[tr.regular]
            w = bt.fit_shrink(tr)
            m = rows.season.eq(s)
            rows.loc[m, col] = bt.apply("shrink", w, rows[m])
            res["fits"].append({"fitted_on": fitset, "season": s, "rows": int(len(tr)), "w": round(w, 4)})
            print("fit", res["fits"][-1], flush=True)
    for s in (2025, 2026, "2025-2026"):
        for grp in ("all", "regular starts"):
            g = rows[rows.season.eq(s)] if s != "2025-2026" else rows[rows.season.isin([2025, 2026])]
            if grp != "all":
                g = g[g.regular]
            y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
            lm = k.log_loss(g.market_p_over, y)
            r = {"season": s, "starts": grp, "rows": int(len(g))}
            for col in ("p_model", "p_blend_all", "p_blend_reg"):
                d = k.log_loss(g[col], y) - lm
                r[col] = {"x1000": round(1e3 * float(d.mean()), 2), "ci95": [round(1e3 * c, 2) for c in k.clustered(d, dates)]}
            res["grades"].append(r)
            print(f"{s!s:<10} {grp:<15} n {r['rows']:5d} | model {r['p_model']['x1000']:+6.2f} | blend (all lines) "
                  f"{r['p_blend_all']['x1000']:+6.2f} {r['p_blend_all']['ci95']} | blend (regular) {r['p_blend_reg']['x1000']:+6.2f} "
                  f"{r['p_blend_reg']['ci95']}", flush=True)
    # W/L of the primary blend's side, half-point main lines, 2025-26
    q = bt.quotes("pitcher_hits_allowed")
    g = rows[rows.season.isin([2025, 2026]) & ((rows.point % 1) == 0.5)].copy()
    g["lean"] = g.p_blend_all - g.market_p_over
    g["side_over"] = g.lean > 0
    g["won"] = np.where(g.side_over, g.y == 1, g.y == 0)
    g["game_date"] = g.game_date.dt.normalize()
    qq = q.merge(g[["game_date", "who", "point"]].drop_duplicates(), on=["game_date", "who", "point"])
    best = {}
    for level, books in (("all books, two-sided", None), ("BetOnline, two-sided", bt.USER_BOOKS)):
        x = qq if books is None else qq[qq.book.isin(books)]
        best[level] = x.groupby(["game_date", "who", "point"]).agg(best_over=("Over", "max"), best_under=("Under", "max")).reset_index()
    for grp in ("all", "regular starts"):
        gg = g if grp == "all" else g[g.regular]
        for thr in (0.0, 0.02, 0.04):
            x = gg[gg.lean.abs() >= thr] if thr else gg
            res["wl"].append({"starts": grp, "level": "all", "lean_at_least_pts": int(100 * thr), "plays": int(len(x)),
                              "won": round(float(x.won.mean()), 4) if len(x) else None, "break_even": None})
            for level, b in best.items():
                z = x.merge(b, on=["game_date", "who", "point"], how="inner")
                price = np.where(z.side_over, z.best_over, z.best_under)
                res["wl"].append({"starts": grp, "level": level, "lean_at_least_pts": int(100 * thr), "plays": int(len(z)),
                                  "won": round(float(z.won.mean()), 4) if len(z) else None,
                                  "break_even": round(float((1 / price).mean()), 4) if len(z) else None})
    for w_ in res["wl"]:
        print("WL", w_, flush=True)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    rows[["game_pk", "pitcher", "game_date", "season", "point", "y", "market_p_over", "p_model", "p_blend_all", "p_blend_reg", "regular"]].to_csv(
        OUT / "rows.csv.gz", index=False)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
