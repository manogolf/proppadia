#!/usr/bin/env python3
"""How much of the strikeout gap to the market is workload? (MLB 2027 off-season, 2026-11-20)

Research only, read-only. Operator 2026-11-20: the open question is what the market has that the
model does not; "Run the split". A strikeout line combines how long the starter will go and how
often he strikes batters out. The same books' pitcher-outs line is the market's own workload view.

For each start with a main strikeout line and a main outs line (2+ books each):
  market workload  batters faced implied by the outs line: the centre mu such that the model's own
                   batters-faced spread (out-of-fold residuals) gives the market's no-vig P(Over outs),
                   outs = round(0.7 x batters faced) -- 0.7 is checked against the starts here;
  hybrid           the pitch-quality two-part model (FEATURES3 + stuff, 2022-24) with its batters-faced
                   centre replaced by the market's;
  split            log loss vs the market of the model and of the hybrid (the hybrid's gain is the share
                   of the gap that is workload); and R^2 of logit(market) - logit(model) on the
                   workload difference (market minus model batters faced).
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
_spec = importlib.util.spec_from_file_location("kmodel", ROOT / "backend/mlb/scripts/research_mlb_pitcher_strikeouts_count_model.py")
k = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(k)
OUT = k.OUT / "workload_split"
GRID = np.arange(6.0, 34.01, 0.25)


def main_lines(mk: pd.DataFrame) -> pd.DataFrame:
    mk = mk[mk.pitcher.notna()].copy()
    mk["pitcher"] = mk.pitcher.astype("int64")
    return mk[mk.books.eq(mk.groupby(["game_date", "pitcher"]).books.transform("max"))].drop_duplicates(["game_date", "pitcher"])


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["game_date"] = pd.to_datetime(starts.game_date)
    starts["pitcher"] = starts.pitcher.astype("int64")
    feats = k.FEATURES3 + k.FEATURES4_ADD
    train = starts[starts.k_bf_shrunk.notna() & starts.season.between(2022, 2024)]
    parts_ = k._with_features(feats, k.fit_two_part, train)
    bf_model, rate_model, edges, spread = parts_
    ko = pd.read_csv(k.OUT / "market_rows.csv.gz")
    ko["game_date"] = pd.to_datetime(ko.game_date)
    kl = ko[ko.main].drop_duplicates(["game_pk", "pitcher"])
    ol = main_lines(k.market_rows("pitcher_outs")).rename(columns={"point": "outs_point", "market_p_over": "outs_p_over",
                                                                   "books": "outs_books"})
    ol["game_date"] = pd.to_datetime(ol.game_date)
    rows = kl.merge(ol[["game_date", "pitcher", "outs_point", "outs_p_over", "outs_books"]], on=["game_date", "pitcher"], how="inner")
    rows = rows.merge(starts[["game_pk", "pitcher", "bf"] + feats], on=["game_pk", "pitcher"], how="left")
    # Recorded outs ~ 0.70 of batters faced for starters (about 4.3 batters per inning).
    ratio = 0.70
    x = rows[feats].astype(float).to_numpy()
    mu_model = bf_model.predict(x)
    p_rate = np.clip(rate_model.predict(x), 0.02, 0.6)
    bins = np.searchsorted(edges, mu_model)
    # Market batters-faced centre: for each start, the grid value whose outs distribution matches P(Over outs).
    sp = spread[bins]                                                       # n x q
    bf_grid = np.clip(np.rint(GRID[None, :, None] + sp[:, None, :]), 1, 40)  # n x grid x q
    outs_grid = np.rint(ratio * bf_grid)
    p_over_outs = (outs_grid > rows.outs_point.to_numpy()[:, None, None]).mean(axis=2)  # n x grid
    idx = np.abs(p_over_outs - rows.outs_p_over.to_numpy()[:, None]).argmin(axis=1)
    mu_market = GRID[idx]
    th = np.floor(rows.point.to_numpy())

    def p_k(mu):
        bf = np.clip(np.rint(mu[:, None] + sp), 1, 40)
        return binom.sf(th[:, None], bf, p_rate[:, None]).mean(axis=1)
    rows["mu_model"], rows["mu_market"] = mu_model, mu_market
    rows["p_model"], rows["p_hybrid"] = p_k(mu_model), p_k(mu_market)
    lg = lambda p: np.log(np.clip(p, 1e-4, 1 - 1e-4) / (1 - np.clip(p, 1e-4, 1 - 1e-4)))  # noqa: E731
    res = {"outs_per_bf_assumed": ratio, "rows_with_both_lines": int(len(rows)), "windows": {}}
    import statsmodels.api as sm
    for name, w in {"2025": rows.game_date.dt.year.eq(2025), "2026": rows.game_date.dt.year.eq(2026),
                    "2024 Aug-Sep (in training)": rows.game_date.dt.year.eq(2024)}.items():
        g = rows[w]
        if g.empty:
            continue
        y = g.y.to_numpy()
        dates = g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
        lm, lmod, lh = k.log_loss(g.market_p_over, y), k.log_loss(g.p_model, y), k.log_loss(g.p_hybrid, y)
        gap = lg(g.market_p_over) - lg(g.p_model)
        dmu = g.mu_market - g.mu_model
        r2 = sm.OLS(gap, sm.add_constant(dmu.to_numpy())).fit().rsquared
        res["windows"][name] = {
            "rows": int(len(g)),
            "model_minus_market_x1000": 1e3 * float((lmod - lm).mean()),
            "model_ci95": [round(1e3 * c, 2) for c in k.clustered(lmod - lm, dates)],
            "hybrid_minus_market_x1000": 1e3 * float((lh - lm).mean()),
            "hybrid_ci95": [round(1e3 * c, 2) for c in k.clustered(lh - lm, dates)],
            "share_of_gap_closed_by_market_workload": float(1 - (lh - lm).mean() / (lmod - lm).mean()),
            "r2_gap_on_workload_difference": float(r2),
            "workload_mae_model_bf": float((g.bf - g.mu_model).abs().mean()),
            "workload_mae_market_bf": float((g.bf - g.mu_market).abs().mean()),
            "mean_bf_actual": float(g.bf.mean()), "mean_mu_model": float(g.mu_model.mean()),
            "mean_mu_market": float(g.mu_market.mean()),
            "sd_logit_gap": float(gap.std())}
    rows.drop(columns=feats).to_csv(OUT / "rows.csv.gz", index=False)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1) + "\n")
    print(json.dumps(res, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
