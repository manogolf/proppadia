#!/usr/bin/env python3
"""Strikeout model overconfidence: rate uncertainty (MLB 2027 off-season, 2026-11-20).

Research only, read-only. Operator 2026-11-20: "Fix overconfidence first" (rather than adopting the
model-market blend). Diagnosis (scratch `tmp/mlb_k_overconf_diag.py`, walk-forward, all starts
2024-26): the means are right (actual on predicted slope 0.98-1.04 for strikeouts, rate and batters
faced) but the spread is too narrow: given actual batters faced, strikeouts vary 1.19x the binomial,
and 1.08-1.13x the model's full predictive variance. The two-part model treats the start's strikeout
rate as known; it is not.

Fix inside the model's predictive distribution (not a post-hoc layer): strikeouts given batters faced
are beta-binomial, mean = the rate model's prediction, intra-start correlation rho estimated by method
of moments on out-of-fold rate predictions of the training seasons (each season predicted by a rate
model fitted on the others), the same way the batters-faced spread is built. Walk-forward as the
candidate (chosen settings + minor-league inputs; 2024 <- 2022-23, 2025 <- 2022-24, 2026 <- 2022-25).

Reported on regular starts' main lines: model alone vs market (binomial and beta-binomial), the
blend weight a shrink-toward-market blend would now need (fitted per season on the graded season
itself, as a diagnostic only: 1.0 = no overconfidence left), and the variance ratio.
"""
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.optimize import minimize
from scipy.stats import betabinom, binom

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / "backend/mlb/scripts" / rel)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


wf = _load("wf", "research_mlb_strikeout_walk_forward.py")
milb = _load("milb", "research_mlb_strikeout_minor_league_priors.py")
k = wf.k
OUT = k.OUT / "overdispersion"
FEATS = wf.FEATS + milb.MILB_FEATURES


def rho_oof(train: pd.DataFrame) -> float:
    """Method-of-moments intra-start correlation from leave-one-season-out rate predictions."""
    from sklearn.ensemble import HistGradientBoostingRegressor
    x = lambda f: f[FEATS].astype(float).to_numpy()  # noqa: E731
    num = den = 0.0
    for s in sorted(train.season.unique()):
        fit_on, held = train[train.season.ne(s)], train[train.season.eq(s)]
        m = HistGradientBoostingRegressor(**k.RATE_KW).fit(x(fit_on), (fit_on.k / fit_on.bf).to_numpy(), sample_weight=fit_on.bf.to_numpy(float))
        p = np.clip(m.predict(x(held)), 0.02, 0.6)
        n = held.bf.to_numpy(float)
        r2 = (held.k.to_numpy() - n * p) ** 2
        base = n * p * (1 - p)
        num += (r2 - base).sum()
        den += (base * (n - 1)).sum()
    return max(float(num / den), 1e-6)


def p_over(frame, parts_, rho, line):
    bf_model, rate_model, edges, spread = parts_
    x = frame[FEATS].astype(float).to_numpy()
    mu = bf_model.predict(x)
    p = np.clip(rate_model.predict(x), 0.02, 0.6)
    bf = np.clip(np.rint(mu[:, None] + spread[np.searchsorted(edges, mu)]), 1, 40)
    th = np.floor(line)[:, None]
    pb = binom.sf(th, bf, p[:, None]).mean(axis=1)
    a, b = p * (1 - rho) / rho, (1 - p) * (1 - rho) / rho
    pbb = betabinom.sf(th, bf, a[:, None], b[:, None]).mean(axis=1)
    ek = (bf * p[:, None]).mean(1)
    vb = (bf * p[:, None] * (1 - p[:, None])).mean(1) + (bf * p[:, None]).var(1)
    vbb = (bf * p[:, None] * (1 - p[:, None]) * (1 + (bf - 1) * rho)).mean(1) + (bf * p[:, None]).var(1)
    return pb, pbb, ek, vb, vbb


def shrink_w(g, col):
    lg = lambda q: np.log(np.clip(q, 1e-4, 1 - 1e-4) / (1 - np.clip(q, 1e-4, 1 - 1e-4)))  # noqa: E731
    lm, d, y = lg(g.market_p_over.to_numpy()), lg(g[col].to_numpy()) - lg(g.market_p_over.to_numpy()), g.y.to_numpy()
    sig = lambda z: 1 / (1 + np.exp(-z))  # noqa: E731
    f = lambda w: -np.mean(y * np.log(sig(lm + w[0] * d)) + (1 - y) * np.log(1 - sig(lm + w[0] * d)))  # noqa: E731
    return float(minimize(f, [0.5], method="Nelder-Mead").x[0])


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    starts, _ = milb.add_minor_league_inputs(starts)
    ok = starts.k_bf_shrunk.notna()
    reg = pd.read_csv(k.OUT / "hybrid_check/rows.csv.gz", parse_dates=["game_date"])[
        ["game_pk", "pitcher", "game_date", "season", "point", "y", "market_p_over", "p_model"]]
    reg = reg.merge(starts[["game_pk", "pitcher", "k", "bf"] + FEATS], on=["game_pk", "pitcher"], how="left")
    res = {"rho": {}, "variance_ratio_all_starts": {}, "grades": []}
    for s in (2024, 2025, 2026):
        tr = starts[ok & starts.season.between(2022, s - 1)]
        k.KW = dict(loss="poisson", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
        k.RATE_KW = dict(loss="squared_error", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
        parts_ = k._with_features(FEATS, k.fit_two_part, tr)
        rho = rho_oof(tr)
        res["rho"][s] = round(rho, 5)
        m = reg.season.eq(s)
        pb, pbb, _, _, _ = p_over(reg[m], parts_, rho, reg[m].point.to_numpy(float))
        reg.loc[m, "p_binom"], reg.loc[m, "p_betabinom"] = pb, pbb
        te = starts[ok & starts.season.eq(s)]
        _, _, ek, vb, vbb = p_over(te, parts_, rho, np.full(len(te), 4.5))
        r2 = ((te.k.to_numpy() - ek) ** 2).mean()
        res["variance_ratio_all_starts"][s] = {"binomial": round(r2 / vb.mean(), 3), "beta_binomial": round(r2 / vbb.mean(), 3)}
        print(s, "rho", round(rho, 5), "variance ratio", res["variance_ratio_all_starts"][s], flush=True)
    assert np.allclose(reg.p_binom, reg.p_model, atol=1e-9), "binomial path must reproduce the candidate"
    for s in (2024, 2025, 2026, "2024-2026"):
        g = reg[reg.season.eq(s)] if s != "2024-2026" else reg
        y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
        lm = k.log_loss(g.market_p_over, y)
        row = {"season": s, "rows": int(len(g))}
        for col in ("p_binom", "p_betabinom"):
            d = k.log_loss(g[col], y) - lm
            row[col] = {"minus_market_x1000": round(1e3 * float(d.mean()), 2), "ci95": [round(1e3 * c, 2) for c in k.clustered(d, dates)],
                        "shrink_w_diagnostic": round(shrink_w(g, col), 3),
                        "mean_abs_gap_pts": round(100 * float((g[col] - g.market_p_over).abs().mean()), 2)}
        dd = k.log_loss(g.p_betabinom, y) - k.log_loss(g.p_binom, y)
        row["betabinom_minus_binom_x1000"] = round(1e3 * float(dd.mean()), 2)
        row["bb_minus_b_ci95"] = [round(1e3 * c, 2) for c in k.clustered(dd, dates)]
        res["grades"].append(row)
        print(s, json.dumps(row), flush=True)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    reg[["game_pk", "pitcher", "game_date", "season", "point", "y", "market_p_over", "p_binom", "p_betabinom"]].to_csv(
        OUT / "rows.csv.gz", index=False)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
