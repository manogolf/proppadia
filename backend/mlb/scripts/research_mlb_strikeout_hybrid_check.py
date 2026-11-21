#!/usr/bin/env python3
"""Is our strikeout rate already as good as the market's? (MLB 2027 off-season, 2026-11-20)

Research only, read-only. Operator 2026-11-20: "Run the hybrid check". The workload split
(`research_mlb_strikeout_workload_split.py`) showed with the old settings that swapping in the market's
workload (batters faced implied by the same books' pitcher-outs line) closed about half the gap. Here
the same swap is done on the current candidate: walk-forward chosen settings with the minor-league
inputs, each graded season fitted on 2022 to the season before only.

For each start with a main strikeout line and a main outs line (2+ books each):
  model    the candidate: its batters-faced centre and spread, binomial with its K per batter faced;
  hybrid   the same with the batters-faced centre replaced by the market's (the centre whose
           distribution, under the model's own spread, gives the market's no-vig P(Over outs);
           outs = round(0.70 x batters faced), as in the workload split).
If the hybrid reaches parity, our rate is as good as the market's and the gap is workload. Graded
2024, 2025, 2026 (no calibration layer), with the rate-only comparison also split by whether the
model and market agree on workload (within one batter).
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
ws = _load("ws", "research_mlb_strikeout_workload_split.py")
k = wf.k
OUT = k.OUT / "hybrid_check"
FEATS = wf.FEATS + milb.MILB_FEATURES
RATIO = 0.70


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    starts, _ = milb.add_minor_league_inputs(starts)
    ok = starts.k_bf_shrunk.notna()
    ko = pd.read_csv(k.OUT / "market_rows.csv.gz", parse_dates=["game_date"])
    kl = ko[ko.main].drop_duplicates(["game_pk", "pitcher"])
    ol = ws.main_lines(k.market_rows("pitcher_outs")).rename(columns={"point": "outs_point", "market_p_over": "outs_p_over",
                                                                      "books": "outs_books"})
    ol["game_date"] = pd.to_datetime(ol.game_date)
    rows = kl.merge(ol[["game_date", "pitcher", "outs_point", "outs_p_over"]], on=["game_date", "pitcher"], how="inner")
    rows = rows.merge(starts[["game_pk", "pitcher", "bf"] + FEATS], on=["game_pk", "pitcher"], how="left")
    rows = rows[rows.season.isin([2024, 2025, 2026])].reset_index(drop=True)
    for c in ("mu_model", "mu_market", "p_rate", "p_model", "p_hybrid"):
        rows[c] = np.nan
    for season in (2024, 2025, 2026):
        m = rows.season.eq(season).to_numpy()
        tr = starts[ok & starts.season.between(2022, season - 1)]
        k.KW = dict(loss="poisson", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
        k.RATE_KW = dict(loss="squared_error", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
        bf_model, rate_model, edges, spread = k._with_features(FEATS, k.fit_two_part, tr)
        g = rows[m]
        x = g[FEATS].astype(float).to_numpy()
        mu = bf_model.predict(x)
        p = np.clip(rate_model.predict(x), 0.02, 0.6)
        sp = spread[np.searchsorted(edges, mu)]
        bf_grid = np.clip(np.rint(ws.GRID[None, :, None] + sp[:, None, :]), 1, 40)
        p_over_outs = (np.rint(RATIO * bf_grid) > g.outs_point.to_numpy()[:, None, None]).mean(axis=2)
        mu_mkt = ws.GRID[np.abs(p_over_outs - g.outs_p_over.to_numpy()[:, None]).argmin(axis=1)]
        th = np.floor(g.point.to_numpy())

        def p_k(centre):
            bf = np.clip(np.rint(centre[:, None] + sp), 1, 40)
            return binom.sf(th[:, None], bf, p[:, None]).mean(axis=1)
        rows.loc[m, "mu_model"], rows.loc[m, "mu_market"], rows.loc[m, "p_rate"] = mu, mu_mkt, p
        rows.loc[m, "p_model"], rows.loc[m, "p_hybrid"] = p_k(mu), p_k(mu_mkt)
    res = {"outs_per_bf_assumed": RATIO, "rows": int(len(rows)), "grades": []}
    rows["agree"] = (rows.mu_market - rows.mu_model).abs().le(1.0)
    for s in (2024, 2025, 2026, "2024-2026"):
        for grp in ("all", "workload agrees (within 1 batter)", "workload differs"):
            g = rows[rows.season.eq(s)] if s != "2024-2026" else rows
            if grp != "all":
                g = g[g.agree.eq(grp.startswith("workload agrees"))]
            y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
            lm, lmod, lh = k.log_loss(g.market_p_over, y), k.log_loss(g.p_model, y), k.log_loss(g.p_hybrid, y)
            r = {"season": s, "starts": grp, "rows": int(len(g)),
                 "model_x1000": round(1e3 * float((lmod - lm).mean()), 2),
                 "model_ci95": [round(1e3 * c, 2) for c in k.clustered(lmod - lm, dates)],
                 "hybrid_x1000": round(1e3 * float((lh - lm).mean()), 2),
                 "hybrid_ci95": [round(1e3 * c, 2) for c in k.clustered(lh - lm, dates)],
                 "workload_mae_model": round(float((g.bf - g.mu_model).abs().mean()), 3),
                 "workload_mae_market": round(float((g.bf - g.mu_market).abs().mean()), 3)}
            res["grades"].append(r)
            print(f"{s!s:<10} {grp:<36} {r['rows']:5d} | model {r['model_x1000']:+6.1f} {r['model_ci95']} | "
                  f"hybrid {r['hybrid_x1000']:+6.1f} {r['hybrid_ci95']} | bf error model {r['workload_mae_model']} "
                  f"market {r['workload_mae_market']}", flush=True)
    rows.drop(columns=FEATS).to_csv(OUT / "rows.csv.gz", index=False)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
