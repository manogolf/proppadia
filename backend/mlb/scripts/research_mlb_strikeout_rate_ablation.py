#!/usr/bin/env python3
"""Which rate-model inputs carry the mid-season fade? Group ablation (MLB 2027 off-season, 2026-11-20).

Research only, read-only. Operator 2026-11-20: "Dig into the fade". The candidate's rate departures from
the market are right about 0.96 of the way in April but 0.41 in May-September once their straight-line
drivers are removed (scratch `tmp/mlb_k_fade_drivers.py`); of the drivers, velocity change is
under-used (2.4x), lineup strikeout rate and whiff rate hold (0.86, 0.92), CSW, chase and the
minor-league anchored rate do not (-0.9, 0.0, -0.3).

Each input group is dropped from the RATE model only (batters faced unchanged); walk-forward as the
candidate (chosen settings; 2024 <- 2022-23, 2025 <- 2022-24, 2026 <- 2022-25). Graded on regular
starts' main lines: log loss vs market, all and May-September, the rate coefficient (actual minus
market-expected strikeouts on the rate departure; 1 = fully right), and paired against the candidate.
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


rm = _load("rm", "research_mlb_strikeout_rate_model.py")
wf, milb, k = rm.wf, rm.milb, rm.k
OUT = k.OUT / "rate_ablation"
BASE = rm.BASE
GROUPS = {
    "recent windows (last 3/5)": [c for c in BASE if any(t in c for t in ("_l3", "_l5"))],
    "season to date": ["k_bf_season", "whiff_season", "csw_season", "chase_season", "bf_season", "starts_season"],
    "prior season / shrunk": ["k_bf_prior", "k_bf_shrunk"],
    "plate discipline (CSW, chase)": [c for c in BASE if c.startswith(("csw", "chase"))],
    "pitch quality (xwhiff, xcsw)": list(k.FEATURES4_ADD),
    "velocity": ["velo_l3", "velo_delta"],
    "opponent lineup": ["opp_k_mean", "opp_k_weighted"],
    "park, home": ["park_k_factor", "is_home"],
    "role, rest, transactions": ["start_share_l10", "pitches_last_app", "rest_capped", "long_absence", "days_since_il_return",
                                 "il_stint_days", "days_since_callup", "prior_starts_l5"],
    "minor leagues": list(milb.MILB_FEATURES),
}


def main() -> int:
    import statsmodels.api as sm
    OUT.mkdir(parents=True, exist_ok=True)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    starts, _ = milb.add_minor_league_inputs(starts)
    ok = starts.k_bf_shrunk.notna()
    reg = pd.read_csv(k.OUT / "hybrid_check/rows.csv.gz", parse_dates=["game_date"])[
        ["game_pk", "pitcher", "game_date", "season", "point", "y", "market_p_over", "mu_model", "mu_market"]]
    reg = reg.merge(starts[["game_pk", "pitcher", "k", "bf"] + BASE], on=["game_pk", "pitcher"], how="left")
    # market-implied rate, as in the rate-model script
    from scipy.stats import binom
    grid = np.arange(0.05, 0.50, 0.0025)
    parts_by_season = {}
    for s in (2024, 2025, 2026):
        tr = starts[ok & starts.season.between(2022, s - 1)]
        k.KW = dict(loss="poisson", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
        k.RATE_KW = dict(loss="squared_error", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
        parts_by_season[s] = k._with_features(BASE, k.fit_two_part, tr)
        _, _, edges, spread = parts_by_season[s]
        m = reg.season.eq(s)
        g = reg[m]
        bf = np.clip(np.rint(g.mu_market.to_numpy()[:, None] + spread[np.searchsorted(edges, g.mu_model.to_numpy())]), 1, 40)
        pg = binom.sf(np.floor(g.point.to_numpy())[:, None, None], bf[:, None, :], grid[None, :, None]).mean(axis=2)
        reg.loc[m, "r_m"] = grid[np.abs(pg - g.market_p_over.to_numpy()[:, None]).argmin(axis=1)]
    res = {"groups": GROUPS, "grades": []}
    variants = {"candidate": BASE, **{f"without {g}": [c for c in BASE if c not in cols] for g, cols in GROUPS.items()}}
    mid = reg.game_date.dt.month.ge(5)
    for v, feats in variants.items():
        col = "p_" + v
        for s in (2024, 2025, 2026):
            from sklearn.ensemble import HistGradientBoostingRegressor
            tr = starts[ok & starts.season.between(2022, s - 1)]
            bf_model, _, edges, spread = parts_by_season[s]
            rate = HistGradientBoostingRegressor(loss="squared_error", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON).fit(
                tr[feats].astype(float).to_numpy(), (tr.k / tr.bf).to_numpy(), sample_weight=tr.bf.to_numpy(float))
            m = reg.season.eq(s)
            p, _, pr = rm.predict(reg[m], (bf_model, rate, edges, spread), BASE, feats, reg[m].point.to_numpy(float))
            reg.loc[m, col], reg.loc[m, "rate_" + v] = p, pr
        row = {"variant": v}
        for name, w in (("all", reg.season.notna()), ("May-Sep", mid)):
            g = reg[w]
            y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
            lm = k.log_loss(g.market_p_over, y)
            d = k.log_loss(g[col], y) - lm
            dc = k.log_loss(g[col], y) - k.log_loss(g["p_candidate"], y)
            f = sm.OLS(g.k - g.mu_market * g.r_m, sm.add_constant(((g["rate_" + v] - g.r_m) * g.mu_market).to_numpy())).fit(
                cov_type="cluster", cov_kwds={"groups": dates})
            row[name] = {"rows": int(len(g)), "minus_market_x1000": round(1e3 * float(d.mean()), 2),
                         "ci95": [round(1e3 * c, 2) for c in k.clustered(d, dates)],
                         "minus_candidate_x1000": round(1e3 * float(dc.mean()), 2),
                         "vs_candidate_ci95": [round(1e3 * c, 2) for c in k.clustered(dc, dates)],
                         "rate_coef": round(float(f.params[1]), 3), "rate_coef_se": round(float(f.bse[1]), 3)}
        res["grades"].append(row)
        a, b = row["all"], row["May-Sep"]
        print(f"{v:<40} all {a['minus_market_x1000']:+6.2f} (vs cand {a['minus_candidate_x1000']:+5.2f} {a['vs_candidate_ci95']}) coef {a['rate_coef']:+.2f}"
              f" | May-Sep {b['minus_market_x1000']:+6.2f} (vs cand {b['minus_candidate_x1000']:+5.2f} {b['vs_candidate_ci95']}) coef {b['rate_coef']:+.2f} ({b['rate_coef_se']:.2f})",
              flush=True)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
