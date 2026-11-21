#!/usr/bin/env python3
"""Where does the strikeout model differ from the market, and who is right? (MLB 2027 off-season, 2026-11-20)

Research only, read-only. Operator 2026-11-20: "Regular starts, move on" -- parity is defined on regular
starts (the books post an outs line), where the walk-forward candidate matches the market 2024-2026.
This is step 4 of the approved plan: find where model and market disagree and whether the model's side
holds. Predictions are the hybrid check's walk-forward model probabilities (each season fitted on 2022 to
the season before; chosen settings + minor-league inputs), main strikeout lines, regular starts only.

Discovery 2024-2025, confirmation 2026; every cut point and segment is fixed before 2026 is looked at
(segments are a predefined list, not searched):

  A  disagreement size: fifths of |model - market| (cut points from discovery); per fifth, log loss
     model minus market, and the market's error in the model's direction, mean (y - market) x sign
     (model - market), in probability points (positive = the model's lean was right);
  B  information beyond the market (measurement only, no calibration layer is adopted): logistic
     y ~ logit(market) + logit(model) fitted on discovery, then scored on 2026 against the market;
  C  segments: lineup strikeout rate fifth, pitcher strikeout rate fifth, line level, pitcher hand,
     home/away, Rockies starters, Coors Field, the model's lean (over/under);
  W/L  for half-point lines, how often the model's side wins when it leans by 3+ and 6+ points
       (all regular starts; the lines here are all two-sided).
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
_spec = importlib.util.spec_from_file_location("kmodel", ROOT / "backend/mlb/scripts/research_mlb_pitcher_strikeouts_count_model.py")
k = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(k)
OUT = k.OUT / "differences"


def logit(p):
    p = np.clip(p, 1e-4, 1 - 1e-4)
    return np.log(p / (1 - p))


def summary(g: pd.DataFrame) -> dict:
    y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
    d = k.log_loss(g.p_model, y) - k.log_loss(g.market_p_over, y)
    lean = np.sign(g.p_model - g.market_p_over).to_numpy()
    me = (y - g.market_p_over.to_numpy()) * lean
    return {"rows": int(len(g)), "model_minus_market_x1000": round(1e3 * float(d.mean()), 2),
            "ci95": [round(1e3 * c, 2) for c in k.clustered(d, dates)],
            "market_error_toward_model_pts": round(100 * float(me.mean()), 2),
            "me_ci95_pts": [round(100 * c, 2) for c in k.clustered(me, dates)],
            "mean_abs_gap_pts": round(100 * float((g.p_model - g.market_p_over).abs().mean()), 2)}


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    r = pd.read_csv(k.OUT / "hybrid_check/rows.csv.gz", parse_dates=["game_date"])
    st = pd.read_csv(k.OUT / "starts.csv.gz", usecols=["game_pk", "pitcher", "opp_k_weighted", "k_bf_shrunk", "throws_r",
                                                       "is_home", "home_team", "fielding_home"])
    games = k.parts("games", ["game_pk", "away_team"]).drop_duplicates("game_pk")
    r = r.merge(st, on=["game_pk", "pitcher"], how="left").merge(games, on="game_pk", how="left")
    r["team"] = np.where(r.fielding_home, r.home_team, r.away_team)
    r["gap"] = r.p_model - r.market_p_over
    disc, conf = r[r.season.isin([2024, 2025])].copy(), r[r.season.eq(2026)].copy()
    res = {"rows": {"discovery_2024_2025": int(len(disc)), "confirmation_2026": int(len(conf))}}

    # A. disagreement size
    cuts = np.quantile(disc.gap.abs(), [0.2, 0.4, 0.6, 0.8])
    res["A_cut_points_pts"] = [round(100 * c, 2) for c in cuts]
    res["A"] = []
    for name, g in (("discovery", disc), ("confirmation", conf)):
        q = np.searchsorted(cuts, g.gap.abs())
        for b in range(5):
            res["A"].append({"set": name, "fifth": b + 1, **summary(g[q == b])})
        res["A"].append({"set": name, "fifth": "all", **summary(g)})

    # B. information beyond the market (measurement only)
    import statsmodels.api as sm
    X = sm.add_constant(np.column_stack([logit(disc.market_p_over), logit(disc.p_model)]))
    fit = sm.Logit(disc.y.to_numpy(), X).fit(disp=0, cov_type="cluster", cov_kwds={"groups": disc.game_date.dt.strftime("%F").to_numpy()})
    Xc = sm.add_constant(np.column_stack([logit(conf.market_p_over), logit(conf.p_model)]), has_constant="add")
    conf["p_blend"] = fit.predict(Xc)
    yc, dc = conf.y.to_numpy(), conf.game_date.dt.strftime("%F").to_numpy()
    db = k.log_loss(conf.p_blend, yc) - k.log_loss(conf.market_p_over, yc)
    res["B"] = {"discovery_weights": {"const": round(float(fit.params[0]), 3), "market": round(float(fit.params[1]), 3),
                                      "model": round(float(fit.params[2]), 3)},
                "se": {"market": round(float(fit.bse[1]), 3), "model": round(float(fit.bse[2]), 3)},
                "blend_on_2026_minus_market_x1000": round(1e3 * float(db.mean()), 2),
                "ci95": [round(1e3 * c, 2) for c in k.clustered(db, dc)],
                "note": "measurement only; no calibration or blend layer adopted without operator approval"}

    # C. predefined segments (discovery cut points)
    kq = np.quantile(disc.opp_k_weighted.dropna(), [0.2, 0.4, 0.6, 0.8])
    pq_ = np.quantile(disc.k_bf_shrunk.dropna(), [0.2, 0.4, 0.6, 0.8])
    segs = {}
    for i in range(5):
        segs[f"lineup K rate fifth {i + 1}"] = lambda g, i=i: np.searchsorted(kq, g.opp_k_weighted) == i
    for i in range(5):
        segs[f"pitcher K rate fifth {i + 1}"] = lambda g, i=i: np.searchsorted(pq_, g.k_bf_shrunk) == i
    segs.update({"line 3.5 or lower": lambda g: g.point <= 3.5, "line 4-5": lambda g: g.point.between(4, 5),
                 "line 5.5-6": lambda g: g.point.between(5.5, 6), "line 6.5 or higher": lambda g: g.point >= 6.5,
                 "right-handed pitcher": lambda g: g.throws_r.eq(1), "left-handed pitcher": lambda g: g.throws_r.eq(0),
                 "home": lambda g: g.is_home.eq(1), "away": lambda g: g.is_home.eq(0),
                 "Rockies starters": lambda g: g.team.eq("COL"), "at Coors Field": lambda g: g.home_team.eq("COL"),
                 "model leans over": lambda g: g.gap > 0, "model leans under": lambda g: g.gap < 0})
    res["C"] = []
    for name, f in segs.items():
        a, b = summary(disc[f(disc)]), summary(conf[f(conf)])
        agree = np.sign(a["model_minus_market_x1000"]) == np.sign(b["model_minus_market_x1000"])
        confirmed = agree and (b["ci95"][1] < 0 or b["ci95"][0] > 0)
        res["C"].append({"segment": name, "discovery": a, "confirmation": b,
                         "same_sign": bool(agree), "confirmed_2026": bool(confirmed)})

    # W/L of the model's side on half-point lines.
    res["WL"] = []
    for name, g in (("discovery", disc), ("confirmation", conf)):
        h = g[(g.point % 1) == 0.5]
        for thr in (0.0, 0.03, 0.06):
            x = h[h.gap.abs() >= thr] if thr else h
            won = np.where(x.gap > 0, x.y == 1, x.y == 0)
            res["WL"].append({"set": name, "lean_at_least_pts": int(100 * thr), "plays": int(len(x)),
                              "model_side_won": round(float(won.mean()), 4) if len(x) else None,
                              "market_prob_of_model_side": round(float(np.where(x.gap > 0, x.market_p_over, 1 - x.market_p_over).mean()), 4) if len(x) else None})
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    r.to_csv(OUT / "rows.csv.gz", index=False)

    pd.set_option("display.width", 250)
    print(json.dumps(res["rows"]), "A cut points (pts):", res["A_cut_points_pts"])
    for a in res["A"]:
        print(f"A {a['set']:<12} fifth {a['fifth']!s:<4} n {a['rows']:5d} |gap| {a['mean_abs_gap_pts']:5.2f} "
              f"model-market {a['model_minus_market_x1000']:+6.1f} {a['ci95']} | market error toward model {a['market_error_toward_model_pts']:+5.2f} pts {a['me_ci95_pts']}")
    print("B", json.dumps(res["B"]))
    for c in res["C"]:
        a, b = c["discovery"], c["confirmation"]
        print(f"C {c['segment']:<24} disc n {a['rows']:4d} {a['model_minus_market_x1000']:+6.1f} {a['ci95']} | 2026 n {b['rows']:4d} "
              f"{b['model_minus_market_x1000']:+6.1f} {b['ci95']} | toward model {a['market_error_toward_model_pts']:+5.2f} / {b['market_error_toward_model_pts']:+5.2f}"
              f"{'  CONFIRMED' if c['confirmed_2026'] else ''}")
    for w in res["WL"]:
        print("WL", w)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
