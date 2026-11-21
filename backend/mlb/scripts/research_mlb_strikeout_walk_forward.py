#!/usr/bin/env python3
"""Walk-forward retrain of the strikeout two-part model (MLB 2027 off-season, 2026-11-20).

Research only, read-only. Operator 2026-11-20: 2024 graded out of sample is +16 like 2025 ("it should
be retrained ... we aren't losing anything by starting over"). Every graded season is now scored only
by a model fitted on earlier seasons:

  2024  fitted on 2022-23   (validation: the only season used to choose settings)
  2025  fitted on 2022-24   (held out)
  2026  fitted on 2022-25   (held out; 2025 had never been in a 2026 fit)

Inputs unchanged: FEATURES3 + pitch quality (FEATURES4_ADD). The in-sample vs out-of-sample gap on
2024 (about 57 log-loss points) says the boosted models memorize their training seasons, so the
settings tried are progressively more regularized (fewer leaves, more starts per leaf, lower learning
rate, stronger L2); the one with the lowest 2024 log loss on outcomes is kept, then graded on 2025 and
2026 against the market (main lines, no calibration layer). The current settings and the simple
baseline (shrunk K/BF x expected batters faced, `p_base`) are reported beside it.

--final (operator 2026-11-20: "retrain through 2026"): fit the chosen settings on every season
2022-2026 and save the fitted parts for 2027 as a candidate, with a manifest. It is not qualified:
criterion 1 (parity on 2025) is not met; its evidence is the walk-forward grades above.
--final --minor-league (operator 2026-11-20: "Refit the candidate" after the input retests): the same
with the minor-league inputs (`research_mlb_strikeout_minor_league_priors.py`, MILB_FEATURES) added,
saved as candidate_2022_2026_milb; evidence: `research_mlb_strikeout_input_retests.py`.

    ./bin/python backend/mlb/scripts/research_mlb_strikeout_walk_forward.py
    ./bin/python backend/mlb/scripts/research_mlb_strikeout_walk_forward.py --final [--minor-league]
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
OUT = k.OUT / "walk_forward"
FEATS = k.FEATURES3 + k.FEATURES4_ADD
COMMON = dict(early_stopping=False, random_state=42)
SETTINGS = {
    "current (15 leaves, lr 0.1, 100 trees)": dict(max_leaf_nodes=15, learning_rate=0.1, max_iter=100, min_samples_leaf=20, l2_regularization=1.0),
    "15 leaves, 100/leaf, lr 0.05": dict(max_leaf_nodes=15, learning_rate=0.05, max_iter=150, min_samples_leaf=100, l2_regularization=5.0),
    "7 leaves, 100/leaf, lr 0.05": dict(max_leaf_nodes=7, learning_rate=0.05, max_iter=200, min_samples_leaf=100, l2_regularization=5.0),
    "7 leaves, 200/leaf, lr 0.03": dict(max_leaf_nodes=7, learning_rate=0.03, max_iter=300, min_samples_leaf=200, l2_regularization=10.0),
    "4 leaves, 200/leaf, lr 0.03": dict(max_leaf_nodes=4, learning_rate=0.03, max_iter=400, min_samples_leaf=200, l2_regularization=10.0),
    "4 leaves, 400/leaf, lr 0.02": dict(max_leaf_nodes=4, learning_rate=0.02, max_iter=500, min_samples_leaf=400, l2_regularization=20.0),
    "2 leaves (additive), 300/leaf, lr 0.05": dict(max_leaf_nodes=2, learning_rate=0.05, max_iter=600, min_samples_leaf=300, l2_regularization=10.0),
}
FOLDS = {2024: (2022, 2023), 2025: (2022, 2024), 2026: (2022, 2025)}


def fit(train: pd.DataFrame, setting: dict):
    k.KW = dict(loss="poisson", **setting, **COMMON)
    k.RATE_KW = dict(loss="squared_error", **setting, **COMMON)
    return k._with_features(FEATS, k.fit_two_part, train)


def predict(frame: pd.DataFrame, parts_) -> np.ndarray:
    return k._with_features(FEATS, k.two_part_p_over, frame, frame.point.to_numpy(float), parts_)[0]


def grade(g: pd.DataFrame, col: str) -> dict:
    y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
    d = k.log_loss(g[col], y) - k.log_loss(g.market_p_over, y)
    return {"x1000": round(1e3 * float(d.mean()), 2), "ci95": [round(1e3 * c, 2) for c in k.clustered(d, dates)]}


CHOSEN = "7 leaves, 200/leaf, lr 0.03"   # lowest 2024 log loss in the walk-forward selection (2026-11-20)


def final_fit(minor_league: bool = False) -> int:
    import hashlib
    import joblib
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    feats, name = FEATS, "candidate_2022_2026"
    status = "NOT QUALIFIED: criterion 1 (parity on 2025) not met; walk-forward 2025 +11.2, 2026 +1.5"
    if minor_league:
        spec = importlib.util.spec_from_file_location("milb", ROOT / "backend/mlb/scripts/research_mlb_strikeout_minor_league_priors.py")
        milb = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(milb)
        starts, _ = milb.add_minor_league_inputs(starts)
        feats, name = FEATS + milb.MILB_FEATURES, "candidate_2022_2026_milb"
        status = ("NOT QUALIFIED: criterion 1 (parity on 2025) not met; walk-forward with minor-league inputs "
                  "2024 +9.4, 2025 +8.4 [2.2, 14.7], 2026 +0.2; supersedes candidate_2022_2026")
    train = starts[starts.k_bf_shrunk.notna() & starts.season.between(2022, 2026)]
    k.KW = dict(loss="poisson", **SETTINGS[CHOSEN], **COMMON)
    k.RATE_KW = dict(loss="squared_error", **SETTINGS[CHOSEN], **COMMON)
    parts_ = k._with_features(feats, k.fit_two_part, train)
    dest = OUT / f"{name}.joblib"
    joblib.dump({"parts": parts_, "features": feats, "settings": SETTINGS[CHOSEN]}, dest)
    bf_model, rate_model, edges, spread = parts_
    x = train[feats].astype(float).to_numpy()
    manifest = {"model": "MLB pitcher strikeouts two-part (batters faced x K per batter faced), candidate",
                "status": status,
                "settings_name": CHOSEN, "settings": SETTINGS[CHOSEN], "features": feats,
                "training_seasons": [2022, 2026], "training_starts": int(len(train)),
                "starts_by_season": train.groupby("season").size().to_dict(),
                "fitted_mean_bf": round(float(bf_model.predict(x).mean()), 3), "actual_mean_bf": round(float(train.bf.mean()), 3),
                "fitted_mean_k_rate": round(float(rate_model.predict(x).mean()), 4),
                "actual_k_rate": round(float(train.k.sum() / train.bf.sum()), 4),
                "file": str(dest.relative_to(ROOT)), "sha256": hashlib.sha256(dest.read_bytes()).hexdigest(),
                "inputs_file_sha256": hashlib.sha256((k.OUT / "starts.csv.gz").read_bytes()).hexdigest()}
    (OUT / f"{name}_manifest.json").write_text(json.dumps(manifest, indent=1, default=str) + "\n")
    print(json.dumps(manifest, indent=1, default=str))
    return 0


def main() -> int:
    if "--final" in sys.argv[1:]:
        OUT.mkdir(parents=True, exist_ok=True)
        return final_fit(minor_league="--minor-league" in sys.argv[1:])
    OUT.mkdir(parents=True, exist_ok=True)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    ok = starts.k_bf_shrunk.notna()
    mk = pd.read_csv(k.OUT / "market_rows.csv.gz", parse_dates=["game_date"])
    rows = mk[mk.main].merge(starts[["game_pk", "pitcher"] + FEATS], on=["game_pk", "pitcher"], how="left")
    res = {"folds": {str(s): list(v) for s, v in FOLDS.items()}, "selection_2024": [], "held_out": []}

    # 1. Choose settings on 2024 only (log loss on outcomes; also vs market for reading).
    v = rows[rows.season.eq(2024)].copy()
    tr24 = starts[ok & starts.season.between(*FOLDS[2024])]
    best, best_ll = None, np.inf
    for name, st in SETTINGS.items():
        parts_ = fit(tr24, st)
        v["p"] = predict(v, parts_)
        ll = float(k.log_loss(v.p, v.y.to_numpy()).mean())
        g = grade(v, "p")
        res["selection_2024"].append({"setting": name, "log_loss_2024": round(ll, 5), "vs_market_x1000": g["x1000"], "ci95": g["ci95"]})
        print(f"2024 | {name:<40} log loss {ll:.5f} | vs market {g['x1000']:+6.1f} {g['ci95']}", flush=True)
        if ll < best_ll:
            best, best_ll = name, ll
    res["chosen"] = best
    print("chosen:", best, flush=True)

    # 2. Walk forward: chosen and current settings, each season fitted on earlier seasons only.
    cur = "current (15 leaves, lr 0.1, 100 trees)"
    rows["p_chosen"], rows["p_current"] = np.nan, np.nan
    for season, (a, b) in FOLDS.items():
        tr = starts[ok & starts.season.between(a, b)]
        m = rows.season.eq(season)
        for col, name in (("p_chosen", best), ("p_current", cur)):
            rows.loc[m, col] = predict(rows[m], fit(tr, SETTINGS[name]))
            if name == best == cur:
                rows.loc[m, "p_current"] = rows.loc[m, "p_chosen"]
                break
        # In-sample check for the chosen settings: the last training season graded by its own fit.
        last = rows[rows.season.eq(b)]
        if len(last):
            last = last.assign(p_in=predict(last, fit(tr, SETTINGS[best])))
            res.setdefault("in_sample_last_training_season", []).append({"fit": f"{a}-{b}", "season": b, **grade(last, "p_in")})
    windows = {"2024 (validation)": rows.season.eq(2024),
               "2025 (held out)": rows.season.eq(2025),
               "2026 Apr-Jul (held out)": rows.game_date.between("2026-03-01", "2026-07-31"),
               "2026 Aug-Sep (held out)": rows.game_date.between("2026-08-01", "2026-09-30"),
               "2026 (held out)": rows.season.eq(2026)}
    for name, w in windows.items():
        g = rows[w]
        r = {"window": name, "rows": int(len(g)), "chosen": grade(g, "p_chosen"), "current": grade(g, "p_current"),
             "simple_baseline": grade(g, "p_base")}
        res["held_out"].append(r)
        print(f"{name:<24} {r['rows']:5d} | chosen {r['chosen']['x1000']:+6.1f} {r['chosen']['ci95']} | current {r['current']['x1000']:+6.1f}"
              f" {r['current']['ci95']} | simple {r['simple_baseline']['x1000']:+6.1f}", flush=True)
    print("in-sample:", res.get("in_sample_last_training_season"))
    rows[["game_pk", "pitcher", "game_date", "season", "point", "y", "market_p_over", "p_base", "p_chosen", "p_current"]].to_csv(
        OUT / "rows.csv.gz", index=False)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
