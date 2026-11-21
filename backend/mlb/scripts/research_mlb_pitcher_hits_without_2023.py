#!/usr/bin/env python3
"""Hits allowed: training without 2023, the shift-ban season (MLB 2027 off-season, 2026-11-21).

Research only, read-only. Operator 2026-11-21: "did we look at results with 2023 removed?" The 2023 rule
change (two infielders each side of second base, all four on the dirt) raised starters' hits per
batter faced to 0.228 (2022 0.224; 2024-26 0.2235 / 0.2233 / 0.221), and every walk-forward fit trains
on it. Training sets (each graded season fitted on earlier seasons only; the batters-faced part
follows the same set):

  all            2022 to the season before (as before)
  without 2023   2022 and 2024 to the season before
  post-ban only  2024 to the season before (2026 only: a fit needs 2+ seasons for the out-of-fold spread;
                 without 2023 likewise has no 2024 grade)

for two hit-rate versions from `research_mlb_pitcher_hits_level_fix.py`: base (absolute hit rate) and
relative + calendar (hit rate relative to the league starter rate to date, plus day of season and the
league hit rate to date). Graded on main hits lines vs the market (no calibration layer), with the
predicted-minus-actual hits.
"""
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
_spec = importlib.util.spec_from_file_location("lf", ROOT / "backend/mlb/scripts/research_mlb_pitcher_hits_level_fix.py")
lf = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(lf)
hm, k = lf.hm, lf.k
OUT = hm.OUT / "without_2023"
SETS = {"all": lambda s, t: s.between(2022, t - 1),
        "without 2023": lambda s, t: s.between(2022, t - 1) & s.ne(2023),
        "post-ban only": lambda s, t: s.between(2024, t - 1)}


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    starts, rows, _ = lf.build()
    ok = starts.k_bf_shrunk.notna() & starts.hits.notna()
    base = hm.BASE + hm.HIT
    versions = {"base": (base, hm.fit, hm.p_over), "relative + calendar": (base + lf.CAL, lf.fit_relative, lf.p_over_relative)}
    res = {"grades": []}
    for vname, (feats, fit_fn, pred_fn) in versions.items():
        for sname, sel in SETS.items():
            col = f"p_{vname}_{sname}"
            for s in (2024, 2025, 2026):
                tr = starts[ok & sel(starts.season, s)]
                if tr.season.nunique() < 2:   # the batters-faced spread is out of fold by season; needs 2+ seasons
                    continue
                parts_ = fit_fn(tr, feats, hm.SETTINGS[lf.CHOSEN])
                m = rows.season.eq(s)
                p, mu, pr = pred_fn(rows[m], parts_, feats)
                rows.loc[m, col], rows.loc[m, "eh_" + col] = p, mu * pr
            for s in (2024, 2025, 2026, "2025-2026"):
                g = rows[rows.season.eq(s)] if s != "2025-2026" else rows[rows.season.isin([2025, 2026])]
                g = g[g[col].notna()] if col in g else g.iloc[:0]
                if g.empty:
                    continue
                y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
                d = k.log_loss(g[col], y) - k.log_loss(g.market_p_over, y)
                r = {"version": vname, "training": sname, "season": s, "rows": int(len(g)),
                     "minus_market_x1000": round(1e3 * float(d.mean()), 2), "ci95": [round(1e3 * c, 2) for c in k.clustered(d, dates)],
                     "pred_minus_actual_hits": round(float((g["eh_" + col] - g.hits).mean()), 3)}
                ref = f"p_{vname}_all"
                if sname != "all" and ref in g:
                    dd = k.log_loss(g[col], y) - k.log_loss(g[ref], y)
                    r["minus_all_x1000"] = round(1e3 * float(dd.mean()), 2)
                    r["vs_all_ci95"] = [round(1e3 * c, 2) for c in k.clustered(dd, dates)]
                res["grades"].append(r)
                print(f"{vname:<20} {sname:<14} {s!s:<10} n {r['rows']:5d} vs market {r['minus_market_x1000']:+6.2f} {r['ci95']} | "
                      f"bias {r['pred_minus_actual_hits']:+.3f}" + (f" | vs all {r['minus_all_x1000']:+5.2f} {r['vs_all_ci95']}" if "minus_all_x1000" in r else ""),
                      flush=True)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
