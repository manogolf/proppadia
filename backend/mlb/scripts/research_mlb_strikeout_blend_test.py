#!/usr/bin/env python3
"""Walk-forward test of a model-market blend for strikeouts (MLB 2027 off-season, 2026-11-20).

Research only, read-only. Operator 2026-11-20: "Approve blend test" -- approval to TEST a blend layer;
nothing is adopted. The differences study found the walk-forward model's lean against the market is
right but about twice too strong. Here the blend's weights for each graded season are fitted only on
earlier seasons:

  2025  fitted on 2024        2026  fitted on 2024-2025      (2024 has no earlier lined season)

Forms (on the logit scale):
  shrink   logit p = logit market + w x (logit model - logit market)        one weight (primary)
  full     logit p = a + b x logit market + c x logit model
Fitting sets: regular starts (books post an outs line; primary) or every main line. Graded on regular
starts' main strikeout lines, log loss vs the no-vig market (no other layer).

W/L of the blend's side (the side the blend favours over the no-vig market), half-point main lines,
by lean size, at three levels: all regular starts; those where some book quotes both sides of that
line (all books; price = the best two-sided price on the blend's side); and where BetOnline quotes both
sides (the operator's only book in these feeds). The break-even rate of the prices taken is shown
beside each W/L.

--final (operator 2026-11-20: "Adopt the blend"): fit the primary form's weight on every regular start
2024-2026 (the candidate's walk-forward probabilities, so no fitted row is in-sample for the model) and
write the blend spec next to the candidate (`walk_forward/candidate_2022_2026_milb_blend.json`).

    ./bin/python backend/mlb/scripts/research_mlb_strikeout_blend_test.py [--final]
"""
from __future__ import annotations

import glob
import importlib.util
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.optimize import minimize

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
_spec = importlib.util.spec_from_file_location("kmodel", ROOT / "backend/mlb/scripts/research_mlb_pitcher_strikeouts_count_model.py")
k = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(k)
OUT = k.OUT / "blend_test"
USER_BOOKS = ("betonlineag",)


def logit(p):
    p = np.clip(np.asarray(p, float), 1e-4, 1 - 1e-4)
    return np.log(p / (1 - p))


def sigmoid(x):
    return 1 / (1 + np.exp(-x))


def fit_shrink(g) -> float:
    lm, d, y = logit(g.market_p_over), logit(g.p_model) - logit(g.market_p_over), g.y.to_numpy()
    f = lambda w: -np.mean(y * np.log(sigmoid(lm + w[0] * d)) + (1 - y) * np.log(1 - sigmoid(lm + w[0] * d)))  # noqa: E731
    return float(minimize(f, [0.5], method="Nelder-Mead").x[0])


def fit_full(g):
    import statsmodels.api as sm
    X = sm.add_constant(np.column_stack([logit(g.market_p_over), logit(g.p_model)]))
    return sm.Logit(g.y.to_numpy(), X).fit(disp=0).params


def apply(form, params, g):
    if form == "shrink":
        return sigmoid(logit(g.market_p_over) + params * (logit(g.p_model) - logit(g.market_p_over)))
    a, b, c = params
    return sigmoid(a + b * logit(g.market_p_over) + c * logit(g.p_model))


def quotes(market: str = "pitcher_strikeouts") -> pd.DataFrame:
    """Per book two-sided quotes on each line (same sources and precedence as market_rows)."""
    local = pd.read_csv(k.LOCAL_LINES)
    local = local[local.market.eq(market)].assign(source="local_history")
    rows = []
    for f in glob.glob(str(k.BACKFILL / "2026" / "*" / "*__close.json")):
        e = json.load(open(f)).get("data") or {}
        for b in e.get("bookmakers", []):
            for m in b.get("markets", []):
                if m["key"] == market:
                    for o in m["outcomes"]:
                        rows.append((e["commence_time"], b["key"], o.get("description"), o["name"], o.get("point"), o.get("price")))
    back = pd.DataFrame(rows, columns=["commence", "book", "pitcher", "side", "point", "price"]).assign(source="backfill_close")
    q = pd.concat([local[back.columns], back], ignore_index=True)
    q["commence"] = pd.to_datetime(q.commence, utc=True)
    q["game_date"] = q.commence.dt.tz_convert("America/New_York").dt.normalize().dt.tz_localize(None)
    q["who"] = q.pitcher.map(k.norm)
    have = set(zip(q[q.source.eq("backfill_close")].game_date, q[q.source.eq("backfill_close")].who))
    q = q[q.source.eq("backfill_close") | ~pd.Series(list(zip(q.game_date, q.who))).isin(have).to_numpy()]
    q["dec"] = np.where(q.price > 0, 1 + q.price / 100, 1 + 100 / -q.price)
    two = q.pivot_table(index=["game_date", "who", "point", "book"], columns="side", values="dec", aggfunc="last")
    return two.dropna(subset=["Over", "Under"]).reset_index()


def final_blend() -> int:
    import hashlib
    reg = pd.read_csv(k.OUT / "hybrid_check/rows.csv.gz", parse_dates=["game_date"])
    reg = reg[reg.season.between(2024, 2026)]
    w = fit_shrink(reg)
    cand = k.OUT / "walk_forward/candidate_2022_2026_milb_manifest.json"
    spec = {"model": "MLB pitcher strikeouts: candidate_2022_2026_milb blended with the market",
            "approved": "operator 2026-11-20, 'Adopt the blend' (forecast combination; calibration-type layer approved for MLB strikeouts)",
            "form": "logit p = logit(market no-vig P(Over)) + w x (logit(model P(Over)) - logit(market))",
            "w": round(w, 4), "fitted_on": "regular starts 2024-2026, main strikeout lines, walk-forward model probabilities",
            "rows": int(len(reg)), "per_season_walk_forward_w": {"2025 (fit 2024)": 0.441, "2026 (fit 2024-25)": 0.4345},
            "scope": "regular starts only: the books post a pitcher-outs line (2+ books) for the start; irregular starts "
                     "(no outs line: openers, bulk and spot starts, call-ups, returns) are excluded",
            "market_input": "median no-vig P(Over) across books quoting both sides, hold <= 1.15, 2+ books, main line",
            "model_distribution": "binomial given batters faced, as graded (the beta-binomial width fix was tested, not adopted)",
            "evidence": "walk-forward blend vs market x1000: 2025 -2.9 [-7.0, 1.4], 2026 -2.9 [-4.9, -0.9], pooled -2.9 [-4.9, -1.1]",
            "candidate_manifest": str(cand.relative_to(ROOT)),
            "candidate_sha256": json.loads(cand.read_text())["sha256"]}
    dest = k.OUT / "walk_forward/candidate_2022_2026_milb_blend.json"
    dest.write_text(json.dumps(spec, indent=1) + "\n")
    print(json.dumps(spec, indent=1))
    return 0


def main() -> int:
    if "--final" in sys.argv[1:]:
        return final_blend()
    OUT.mkdir(parents=True, exist_ok=True)
    reg = pd.read_csv(k.OUT / "hybrid_check/rows.csv.gz", parse_dates=["game_date"])          # regular starts
    allm = pd.read_csv(k.OUT / "input_retests/rows.csv.gz", parse_dates=["game_date"]).rename(
        columns={"p_minor-league priors": "p_model"})                                         # every main line
    res = {"fits": [], "grades": [], "wl": []}
    for form in ("shrink", "full"):
        for fitset, src in (("regular starts", reg), ("every main line", allm)):
            col = f"p_{form}_{'reg' if fitset == 'regular starts' else 'all'}"
            reg[col] = np.nan
            for season in (2025, 2026):
                tr = src[src.season.between(2024, season - 1)]
                params = fit_shrink(tr) if form == "shrink" else fit_full(tr)
                m = reg.season.eq(season)
                reg.loc[m, col] = apply(form, params, reg[m])
                res["fits"].append({"form": form, "fitted_on": fitset, "season": season, "training_rows": int(len(tr)),
                                    "params": np.round(np.atleast_1d(params), 4).tolist()})
            for s in (2025, 2026, "2025-2026"):
                g = reg[reg.season.eq(s)] if s != "2025-2026" else reg[reg.season.isin([2025, 2026])]
                y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
                lm = k.log_loss(g.market_p_over, y)
                d, dm = k.log_loss(g[col], y) - lm, k.log_loss(g.p_model, y) - lm
                res["grades"].append({"form": form, "fitted_on": fitset, "season": s, "rows": int(len(g)),
                                      "blend_minus_market_x1000": round(1e3 * float(d.mean()), 2),
                                      "ci95": [round(1e3 * c, 2) for c in k.clustered(d, dates)],
                                      "model_alone_x1000": round(1e3 * float(dm.mean()), 2)})
    # W/L, primary blend (shrink, fitted on regular starts), 2025-2026, half-point lines.
    q = quotes()
    g = reg[reg.season.isin([2025, 2026]) & ((reg.point % 1) == 0.5)].copy()
    g["p"] = g.p_shrink_reg
    g["lean"] = g.p - g.market_p_over
    g["side_over"] = g.lean > 0
    g["won"] = np.where(g.side_over, g.y == 1, g.y == 0)
    g["game_date"] = g.game_date.dt.normalize()
    qq = q.merge(g[["game_date", "who", "point"]].drop_duplicates(), on=["game_date", "who", "point"])
    best = {}
    for level, books in (("all books, two-sided", None), ("BetOnline, two-sided", USER_BOOKS)):
        x = qq if books is None else qq[qq.book.isin(books)]
        b = x.groupby(["game_date", "who", "point"]).agg(best_over=("Over", "max"), best_under=("Under", "max")).reset_index()
        best[level] = b
    for s in (2025, 2026, "2025-2026"):
        gs = g[g.season.eq(s)] if s != "2025-2026" else g
        for thr in (0.0, 0.02, 0.04):
            x = gs[gs.lean.abs() >= thr] if thr else gs
            res["wl"].append({"season": s, "level": "all regular starts", "lean_at_least_pts": int(100 * thr),
                              "plays": int(len(x)), "won": round(float(x.won.mean()), 4) if len(x) else None,
                              "break_even": None})
            for level, b in best.items():
                z = x.merge(b, on=["game_date", "who", "point"], how="inner")
                price = np.where(z.side_over, z.best_over, z.best_under)
                res["wl"].append({"season": s, "level": level, "lean_at_least_pts": int(100 * thr), "plays": int(len(z)),
                                  "won": round(float(z.won.mean()), 4) if len(z) else None,
                                  "break_even": round(float((1 / price).mean()), 4) if len(z) else None})
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    reg.to_csv(OUT / "rows.csv.gz", index=False)
    for f in res["fits"]:
        print("fit", f)
    for r in res["grades"]:
        print(f"{r['form']:<6} {r['fitted_on']:<16} {r['season']!s:<10} n {r['rows']:5d} blend {r['blend_minus_market_x1000']:+6.2f} "
              f"{r['ci95']} | model alone {r['model_alone_x1000']:+6.2f}")
    for w in res["wl"]:
        print(f"WL {w['season']!s:<10} {w['level']:<22} lean>={w['lean_at_least_pts']} plays {w['plays']:5d} won {w['won']} break-even {w['break_even']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
