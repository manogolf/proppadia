#!/usr/bin/env python3
"""Strikeout rate model: its own settings and recency-weighted form (MLB 2027 off-season, 2026-11-20).

Research only, read-only. Operator 2026-11-20: keep investigating rather than adopt the blend. The
model's rate departures from the market are right about 56% of the way; by group (scratch
`tmp/mlb_k_rate_departure_where.py`) they are nearly fully right in April (0.98) and a pitcher's first
0-4 starts (0.88) and fade later (0.32-0.57); actual rates respond to recent form about twice as much
as the model does (0.12 vs 0.07 per unit of last-5 minus shrunk rate), and the model's lineup
weighting matches outcomes (1.37 vs 1.32; market 1.04).

Variants of the rate part only (the batters-faced part is unchanged: chosen settings, candidate
inputs; walk-forward, 2024 <- 2022-23, 2025 <- 2022-24, 2026 <- 2022-25):
  A   candidate (rate model shares the batters-faced settings)
  B   rate-specific settings, chosen on 2024 binomial deviance of strikeouts alone
  C   A + recency-weighted inputs: exponentially weighted K/BF, whiff and CSW over earlier starts
      (half-lives 3 and 8 starts, strictly before the game, BF-weighted for K/BF)
  D   B's settings + C's inputs
Graded on regular starts' main lines vs the market (binomial, as the candidate), with the rate
coefficient (actual minus market-expected strikeouts on the rate departure; 1 = fully right) and the
shrink weight a blend would need (diagnostic, fitted on the graded season).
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


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / "backend/mlb/scripts" / rel)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


wf = _load("wf", "research_mlb_strikeout_walk_forward.py")
milb = _load("milb", "research_mlb_strikeout_minor_league_priors.py")
od = _load("od", "research_mlb_strikeout_overdispersion.py")
k = wf.k
OUT = k.OUT / "rate_model"
BASE = wf.FEATS + milb.MILB_FEATURES
EW = ["k_bf_ew3", "k_bf_ew8", "whiff_ew3", "whiff_ew8", "csw_ew3", "csw_ew8"]
RATE_SETTINGS = {
    "shared (7 leaves, 200/leaf, lr 0.03)": wf.SETTINGS[wf.CHOSEN],
    "15 leaves, 100/leaf, lr 0.05": dict(max_leaf_nodes=15, learning_rate=0.05, max_iter=200, min_samples_leaf=100, l2_regularization=5.0),
    "15 leaves, 50/leaf, lr 0.05": dict(max_leaf_nodes=15, learning_rate=0.05, max_iter=300, min_samples_leaf=50, l2_regularization=5.0),
    "31 leaves, 100/leaf, lr 0.03": dict(max_leaf_nodes=31, learning_rate=0.03, max_iter=400, min_samples_leaf=100, l2_regularization=10.0),
    "7 leaves, 400/leaf, lr 0.03": dict(max_leaf_nodes=7, learning_rate=0.03, max_iter=300, min_samples_leaf=400, l2_regularization=10.0),
    "4 leaves, 200/leaf, lr 0.05": dict(max_leaf_nodes=4, learning_rate=0.05, max_iter=400, min_samples_leaf=200, l2_regularization=10.0),
}


def ew_inputs(starts: pd.DataFrame) -> pd.DataFrame:
    """Exponentially weighted per-start rates over earlier starts (any season), strictly before the game."""
    pg, _ = k.pitcher_games()
    pg["pitcher"] = pg.pitcher.astype("int64")
    s = pg[pg.is_start].sort_values(["pitcher", "game_date", "game_pk"]).copy()
    out = s[["game_pk", "pitcher"]].copy()
    g = s.groupby("pitcher", sort=False)
    for hl in (3, 8):
        a = 1 - 0.5 ** (1 / hl)
        ewm = lambda c: g[c].transform(lambda x: x.shift(1).ewm(alpha=a, min_periods=1).mean())  # noqa: E731
        out[f"k_bf_ew{hl}"] = ewm("k") / ewm("bf")
        out[f"whiff_ew{hl}"] = ewm("whiffs") / ewm("swings")
        out[f"csw_ew{hl}"] = ewm("csws") / ewm("pitches")
    return out


def fit_parts(train, feats_bf, feats_rate, rate_setting):
    """Two-part fit with separate input lists and settings for the batters-faced and rate parts."""
    from sklearn.ensemble import HistGradientBoostingRegressor
    k.KW = dict(loss="poisson", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
    bf_model, _, edges, spread = k._with_features(feats_bf, k.fit_two_part, train)
    rk = dict(loss="squared_error", **rate_setting, **wf.COMMON)
    rate_model = HistGradientBoostingRegressor(**rk).fit(train[feats_rate].astype(float).to_numpy(),
                                                         (train.k / train.bf).to_numpy(), sample_weight=train.bf.to_numpy(float))
    return bf_model, rate_model, edges, spread


def predict(frame, parts_, feats_bf, feats_rate, line):
    bf_model, rate_model, edges, spread = parts_
    mu = bf_model.predict(frame[feats_bf].astype(float).to_numpy())
    p = np.clip(rate_model.predict(frame[feats_rate].astype(float).to_numpy()), 0.02, 0.6)
    bf = np.clip(np.rint(mu[:, None] + spread[np.searchsorted(edges, mu)]), 1, 40)
    return binom.sf(np.floor(line)[:, None], bf, p[:, None]).mean(axis=1), mu, p


def deviance(k_, n, p):
    p = np.clip(p, 1e-4, 1 - 1e-4)
    return -float(np.mean(k_ * np.log(p) + (n - k_) * np.log(1 - p)))


def main() -> int:
    import statsmodels.api as sm
    OUT.mkdir(parents=True, exist_ok=True)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    starts, _ = milb.add_minor_league_inputs(starts)
    starts = starts.merge(ew_inputs(starts), on=["game_pk", "pitcher"], how="left")
    ok = starts.k_bf_shrunk.notna()
    reg = pd.read_csv(k.OUT / "hybrid_check/rows.csv.gz", parse_dates=["game_date"])[
        ["game_pk", "pitcher", "game_date", "season", "point", "y", "market_p_over", "p_model", "mu_model", "mu_market"]]
    reg = reg.merge(starts[["game_pk", "pitcher", "k", "bf"] + BASE + EW], on=["game_pk", "pitcher"], how="left")
    # Market-implied rate: with the market's workload centre (outs line) and the model's batters-faced
    # spread, the rate that reproduces the market's P(Over strikeouts).
    grid = np.arange(0.05, 0.50, 0.0025)
    reg["r_m"] = np.nan
    for s in (2024, 2025, 2026):
        k.KW = dict(loss="poisson", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
        k.RATE_KW = dict(loss="squared_error", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
        _, _, edges, spread = k._with_features(BASE, k.fit_two_part, starts[ok & starts.season.between(2022, s - 1)])
        m = reg.season.eq(s)
        g = reg[m]
        bf = np.clip(np.rint(g.mu_market.to_numpy()[:, None] + spread[np.searchsorted(edges, g.mu_model.to_numpy())]), 1, 40)
        pg = binom.sf(np.floor(g.point.to_numpy())[:, None, None], bf[:, None, :], grid[None, :, None]).mean(axis=2)
        reg.loc[m, "r_m"] = grid[np.abs(pg - g.market_p_over.to_numpy()[:, None]).argmin(axis=1)]
    res = {"selection_2024": [], "grades": []}
    # B: rate settings chosen on 2024 strikeout deviance (rate part only, actual batters faced), A's inputs.
    tr24, te24 = starts[ok & starts.season.between(2022, 2023)], starts[ok & starts.season.eq(2024)]
    best, best_dev = {}, {}
    for inputs_name, feats in (("candidate inputs", BASE), ("+ recency-weighted", BASE + EW)):
        from sklearn.ensemble import HistGradientBoostingRegressor
        for name, st in RATE_SETTINGS.items():
            m = HistGradientBoostingRegressor(loss="squared_error", **st, **wf.COMMON).fit(
                tr24[feats].astype(float).to_numpy(), (tr24.k / tr24.bf).to_numpy(), sample_weight=tr24.bf.to_numpy(float))
            dv = deviance(te24.k.to_numpy(), te24.bf.to_numpy(), m.predict(te24[feats].astype(float).to_numpy()))
            res["selection_2024"].append({"inputs": inputs_name, "rate_settings": name, "deviance_per_start": round(dv, 5)})
            print(f"2024 select | {inputs_name:<18} | {name:<38} deviance {dv:.5f}", flush=True)
            if dv < best_dev.get(inputs_name, np.inf):
                best[inputs_name], best_dev[inputs_name] = name, dv
    shared = "shared (7 leaves, 200/leaf, lr 0.03)"
    variants = {"A candidate": (BASE, shared), "B rate settings": (BASE, best["candidate inputs"]),
                "C + recency inputs": (BASE + EW, shared), "D both": (BASE + EW, best["+ recency-weighted"])}
    res["chosen_rate_settings"] = best
    for v, (feats_rate, setting) in variants.items():
        col = "p_" + v[0]
        reg[col], reg["rate_" + v[0]] = np.nan, np.nan
        for s in (2024, 2025, 2026):
            tr = starts[ok & starts.season.between(2022, s - 1)]
            parts_ = fit_parts(tr, BASE, feats_rate, RATE_SETTINGS[setting])
            m = reg.season.eq(s)
            p, mu, pr = predict(reg[m], parts_, BASE, feats_rate, reg[m].point.to_numpy(float))
            reg.loc[m, col], reg.loc[m, "rate_" + v[0]] = p, pr
        for s in (2024, 2025, 2026, "2024-2026"):
            g = reg[reg.season.eq(s)] if s != "2024-2026" else reg
            y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
            d = k.log_loss(g[col], y) - k.log_loss(g.market_p_over, y)
            rd = (g["rate_" + v[0]] - g.r_m) * g.mu_market
            f = sm.OLS(g.k - g.mu_market * g.r_m, sm.add_constant(rd.to_numpy())).fit(cov_type="cluster", cov_kwds={"groups": dates})
            row = {"variant": v, "rate_settings": setting, "season": s, "rows": int(len(g)),
                   "minus_market_x1000": round(1e3 * float(d.mean()), 2), "ci95": [round(1e3 * c, 2) for c in k.clustered(d, dates)],
                   "rate_coef": round(float(f.params[1]), 3), "rate_coef_se": round(float(f.bse[1]), 3),
                   "shrink_w_diagnostic": round(od.shrink_w(g, col), 3)}
            res["grades"].append(row)
            print(f"{v:<20} {s!s:<10} n {row['rows']:5d} vs market {row['minus_market_x1000']:+6.2f} {row['ci95']} | rate coef "
                  f"{row['rate_coef']:+.2f} ({row['rate_coef_se']:.2f}) | blend w {row['shrink_w_diagnostic']}", flush=True)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    reg[["game_pk", "pitcher", "game_date", "season", "point", "y", "market_p_over"] + [c for c in reg if c.startswith(("p_", "rate_"))]].to_csv(
        OUT / "rows.csv.gz", index=False)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
