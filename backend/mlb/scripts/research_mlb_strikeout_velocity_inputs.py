#!/usr/bin/env python3
"""Sharper fastball-velocity inputs for the strikeout model (MLB 2027 off-season, 2026-11-20).

Research only, read-only. Operator 2026-11-20: "Test velocity inputs". In the fade analysis the
departures from the market driven by velocity change are right about 2.4x over in May-September (the
model under-uses velocity), and dropping the velocity group costs +2.4 x1000. The candidate's velocity
inputs are coarse: last-3-starts fastball velocity (velo_l3) and its gap to the season mean
(velo_delta). Added here, all strictly before the game, from each appearance's mean four-seam/sinker
velocity (`pitcher_games` fb_v), starts and relief alike:

  velo_last            the last appearance's fastball velocity
  velo_last_vs_season  last appearance minus the season-to-date mean (earlier appearances only)
  velo_last_vs_prior   last appearance minus the previous season's mean
  velo_season_vs_prior season-to-date mean minus the previous season's mean
  velo_trend           mean of the last 2 starts minus the mean of the 3 starts before them
  velo_ew3_vs_season   exponentially weighted velocity (half-life 3 appearances) minus the season mean

Variants (walk-forward as the candidate; 2024 <- 2022-23, 2025 <- 2022-24, 2026 <- 2022-25):
  rate      the new inputs in the rate model only
  both      in the rate and batters-faced models (a velocity drop may also shorten the start)
Graded on regular starts' main lines vs the market, all and May-September, paired against the
candidate, with the rate coefficient (1 = the rate departure fully right).
"""
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import binom

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
_spec = importlib.util.spec_from_file_location("rm", ROOT / "backend/mlb/scripts/research_mlb_strikeout_rate_model.py")
rm = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(rm)
wf, milb, k = rm.wf, rm.milb, rm.k
OUT = k.OUT / "velocity_inputs"
BASE = rm.BASE
VELO = ["velo_last", "velo_last_vs_season", "velo_last_vs_prior", "velo_season_vs_prior", "velo_trend", "velo_ew3_vs_season"]


def velocity_inputs() -> pd.DataFrame:
    pg, _ = k.pitcher_games()
    pg["pitcher"] = pg.pitcher.astype("int64")
    a = pg.dropna(subset=["fb_v"]).sort_values(["pitcher", "game_date", "game_pk"]).copy()
    g = a.groupby("pitcher", sort=False)
    a["velo_last"] = g.fb_v.shift(1)
    a["last_season"] = g.season.shift(1)
    gs = a.groupby(["pitcher", "season"], sort=False)
    a["season_mean"] = gs.fb_v.transform(lambda x: x.shift(1).expanding().mean())
    prior = a.groupby(["pitcher", "season"]).fb_v.mean().rename("prior_mean").reset_index()
    prior["season"] += 1
    a = a.merge(prior, on=["pitcher", "season"], how="left")
    same = a.last_season.eq(a.season)
    a["velo_last_vs_season"] = (a.velo_last - a.season_mean).where(same)
    a["velo_last_vs_prior"] = a.velo_last - a.prior_mean
    a["velo_season_vs_prior"] = a.season_mean - a.prior_mean
    a["velo_ew3_vs_season"] = a.groupby("pitcher", sort=False).fb_v.transform(
        lambda x: x.shift(1).ewm(halflife=3, min_periods=1).mean()) - a.season_mean
    s = a[a.is_start].copy()
    gst = s.groupby("pitcher", sort=False).fb_v
    last2 = gst.transform(lambda x: x.shift(1).rolling(2, min_periods=2).mean())
    prev3 = gst.transform(lambda x: x.shift(3).rolling(3, min_periods=2).mean())
    s["velo_trend"] = last2 - prev3
    out = a[["game_pk", "pitcher"] + [c for c in VELO if c != "velo_trend"]].merge(
        s[["game_pk", "pitcher", "velo_trend"]], on=["game_pk", "pitcher"], how="left")
    return out


def main() -> int:
    import statsmodels.api as sm
    OUT.mkdir(parents=True, exist_ok=True)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    starts, _ = milb.add_minor_league_inputs(starts)
    starts = starts.merge(velocity_inputs(), on=["game_pk", "pitcher"], how="left")
    ok = starts.k_bf_shrunk.notna()
    reg = pd.read_csv(k.OUT / "hybrid_check/rows.csv.gz", parse_dates=["game_date"])[
        ["game_pk", "pitcher", "game_date", "season", "point", "y", "market_p_over", "mu_model", "mu_market"]]
    reg = reg.merge(starts[["game_pk", "pitcher", "k", "bf"] + BASE + VELO], on=["game_pk", "pitcher"], how="left")
    # Market-implied rate (as research_mlb_strikeout_rate_model.py).
    grid = np.arange(0.05, 0.50, 0.0025)
    for s in (2024, 2025, 2026):
        k.KW = dict(loss="poisson", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
        k.RATE_KW = dict(loss="squared_error", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
        _, _, edges, spread = k._with_features(BASE, k.fit_two_part, starts[ok & starts.season.between(2022, s - 1)])
        m = reg.season.eq(s)
        g = reg[m]
        bf = np.clip(np.rint(g.mu_market.to_numpy()[:, None] + spread[np.searchsorted(edges, g.mu_model.to_numpy())]), 1, 40)
        pg = binom.sf(np.floor(g.point.to_numpy())[:, None, None], bf[:, None, :], grid[None, :, None]).mean(axis=2)
        reg.loc[m, "r_m"] = grid[np.abs(pg - g.market_p_over.to_numpy()[:, None]).argmin(axis=1)]
    shared = wf.SETTINGS[wf.CHOSEN]
    variants = {"candidate": (BASE, BASE), "rate": (BASE, BASE + VELO), "both": (BASE + VELO, BASE + VELO)}
    res = {"coverage_2024_2026": {c: round(float(starts[starts.season.ge(2024)][c].notna().mean()), 3) for c in VELO}, "grades": []}
    print(json.dumps(res["coverage_2024_2026"]), flush=True)
    mid = reg.game_date.dt.month.ge(5)
    for v, (fbf, fr) in variants.items():
        for s in (2024, 2025, 2026):
            tr = starts[ok & starts.season.between(2022, s - 1)]
            parts_ = rm.fit_parts(tr, fbf, fr, shared)
            m = reg.season.eq(s)
            p, mu, pr = rm.predict(reg[m], parts_, fbf, fr, reg[m].point.to_numpy(float))
            reg.loc[m, "p_" + v], reg.loc[m, "rate_" + v] = p, pr
        row = {"variant": v}
        for name, w in (("all", reg.season.notna()), ("May-Sep", mid)):
            g = reg[w]
            y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
            d = k.log_loss(g["p_" + v], y) - k.log_loss(g.market_p_over, y)
            dc = k.log_loss(g["p_" + v], y) - k.log_loss(g.p_candidate, y)
            f = sm.OLS(g.k - g.mu_market * g.r_m, sm.add_constant(((g["rate_" + v] - g.r_m) * g.mu_market).to_numpy())).fit(
                cov_type="cluster", cov_kwds={"groups": dates})
            row[name] = {"rows": int(len(g)), "minus_market_x1000": round(1e3 * float(d.mean()), 2),
                         "ci95": [round(1e3 * c, 2) for c in k.clustered(d, dates)],
                         "minus_candidate_x1000": round(1e3 * float(dc.mean()), 2),
                         "vs_candidate_ci95": [round(1e3 * c, 2) for c in k.clustered(dc, dates)],
                         "rate_coef": round(float(f.params[1]), 3), "rate_coef_se": round(float(f.bse[1]), 3)}
        for s in (2024, 2025, 2026):
            g = reg[reg.season.eq(s)]
            y = g.y.to_numpy()
            row[str(s)] = round(1e3 * float((k.log_loss(g["p_" + v], y) - k.log_loss(g.market_p_over, y)).mean()), 2)
        res["grades"].append(row)
        a, b = row["all"], row["May-Sep"]
        print(f"{v:<10} all {a['minus_market_x1000']:+6.2f} {a['ci95']} vs cand {a['minus_candidate_x1000']:+5.2f} {a['vs_candidate_ci95']} coef {a['rate_coef']:+.2f}"
              f" | May-Sep {b['minus_market_x1000']:+6.2f} vs cand {b['minus_candidate_x1000']:+5.2f} {b['vs_candidate_ci95']} coef {b['rate_coef']:+.2f}"
              f" | by season {row['2024']:+.1f} {row['2025']:+.1f} {row['2026']:+.1f}", flush=True)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
