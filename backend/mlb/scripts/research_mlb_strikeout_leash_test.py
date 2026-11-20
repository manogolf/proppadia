#!/usr/bin/env python3
"""Who goes deep? Leash inputs for the strikeout model (MLB 2027 off-season, 2026-11-20).

Research only, read-only. Operator 2026-11-20: "Run the test". Most starters leave in the 5th-6th;
62% of the model's gap to the market sits in starts that went 7 innings or more, where the market's
workload view (outs line) is higher than the model's. Inputs, all strictly before the game:

  pitcher   share of the last 10 starts reaching the 7th and reaching 100 pitches (missing under 3
            earlier starts), most pitches in the last 5 starts, pitches per batter faced over the last
            5 starts and season to date (efficiency), season-to-date share reaching the 7th;
  team      the fielding team's starters this season before the game: share reaching the 7th, mean
            pitches and batters faced (the manager's leash); the previous season's share for April;
  bullpen   the team's relief pitches the day before and over the three days before.

Model: the pitch-quality two-part model (FEATURES3 + stuff, 2022-24 training) refitted with these
inputs; graded on the same market rows (main lines, no calibration layer), overall and by the inning
the starter left (descriptive split by outcome), with batters-faced error.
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
OUT = k.OUT / "leash_test"
LEASH = ["deep_l10", "p100_l10", "pitches_max_l5", "ppbf_l5", "ppbf_season", "deep_season",
         "team_deep_season", "team_pitches_season", "team_bf_season", "team_deep_prior",
         "pen_pitches_d1", "pen_pitches_d3"]


def appearances() -> pd.DataFrame:
    pg, _ = k.pitcher_games()
    pg["pitcher"] = pg.pitcher.astype("int64")
    pa = k.parts("plate_appearances", ["game_pk", "game_type", "pitcher", "inning", "away_team"])
    pa = pa[pa.game_type.eq("R")]
    pa["inning"] = pd.to_numeric(pa.inning, errors="coerce")
    pa["pitcher"] = pa.pitcher.astype("int64")
    last = pa.groupby(["game_pk", "pitcher"]).inning.max().rename("last_inn").reset_index()
    away = pa.drop_duplicates("game_pk")[["game_pk", "away_team"]]
    pg = pg.merge(last, on=["game_pk", "pitcher"], how="left").merge(away, on="game_pk", how="left")
    pg["team"] = np.where(pg.fielding_home, pg.home_team, pg.away_team)
    pg["game_date"] = pd.to_datetime(pg.game_date)
    return pg


def leash_inputs(pg: pd.DataFrame) -> pd.DataFrame:
    s = pg[pg.is_start].sort_values(["pitcher", "game_date", "game_pk"]).copy()
    s["deep"] = (s.last_inn >= 7).astype(float)
    s["p100"] = (s.pitches >= 100).astype(float)
    g = s.groupby("pitcher", sort=False)
    s["deep_l10"] = g.deep.transform(lambda x: x.shift(1).rolling(10, min_periods=3).mean())
    s["p100_l10"] = g.p100.transform(lambda x: x.shift(1).rolling(10, min_periods=3).mean())
    s["pitches_max_l5"] = g.pitches.transform(lambda x: x.shift(1).rolling(5, min_periods=1).max())
    s["ppbf_l5"] = (g.pitches.transform(lambda x: x.shift(1).rolling(5, min_periods=3).sum())
                    / g.bf.transform(lambda x: x.shift(1).rolling(5, min_periods=3).sum()))
    gs = s.groupby(["pitcher", "season"], sort=False)
    n = gs.cumcount()
    s["ppbf_season"] = (gs.pitches.cumsum() - s.pitches) / (gs.bf.cumsum() - s.bf).replace(0, np.nan)
    s["deep_season"] = ((gs.deep.cumsum() - s.deep) / n.replace(0, np.nan))
    # Team (fielding team) starters, season to date before the game date (same-day games excluded).
    t = s.groupby(["team", "season", "game_date"]).agg(d=("deep", "sum"), p=("pitches", "sum"), b=("bf", "sum"),
                                                       n=("deep", "size")).reset_index().sort_values("game_date")
    tg = t.groupby(["team", "season"])
    for c in ("d", "p", "b", "n"):
        t[f"{c}_c"] = tg[c].cumsum() - t[c]
    t["team_deep_season"] = t.d_c / t.n_c.replace(0, np.nan)
    t["team_pitches_season"] = t.p_c / t.n_c.replace(0, np.nan)
    t["team_bf_season"] = t.b_c / t.n_c.replace(0, np.nan)
    prior = s.groupby(["team", "season"]).deep.mean().rename("team_deep_prior").reset_index()
    prior["season"] += 1
    s = s.merge(t[["team", "season", "game_date", "team_deep_season", "team_pitches_season", "team_bf_season"]],
                on=["team", "season", "game_date"], how="left").merge(prior, on=["team", "season"], how="left")
    # Bullpen: the team's relief pitches on the previous day and over the three previous days.
    pen = pg[~pg.is_start].groupby(["team", "game_date"]).pitches.sum().rename("pp").reset_index()
    for lag in (1, 2, 3):
        s = s.merge(pen.assign(game_date=pen.game_date + pd.Timedelta(days=lag)).rename(columns={"pp": f"pp{lag}"}),
                    on=["team", "game_date"], how="left")
    s["pen_pitches_d1"] = s.pp1.fillna(0)
    s["pen_pitches_d3"] = s[["pp1", "pp2", "pp3"]].fillna(0).sum(axis=1)
    return s[["game_pk", "pitcher", "last_inn"] + LEASH]


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    li = leash_inputs(appearances())
    starts = starts.drop(columns=[c for c in LEASH + ["last_inn"] if c in starts]).merge(li, on=["game_pk", "pitcher"], how="left")
    base = k.FEATURES3 + k.FEATURES4_ADD
    feats = base + LEASH
    train = starts[starts.k_bf_shrunk.notna() & starts.season.between(2022, 2024)]
    fb = k._with_features(base, k.fit_two_part, train)
    fl = k._with_features(feats, k.fit_two_part, train)
    mk = pd.read_csv(k.OUT / "market_rows.csv.gz")
    rows = mk[mk.main].merge(starts[["game_pk", "pitcher", "bf", "last_inn"] + feats], on=["game_pk", "pitcher"], how="left")
    pt = rows.point.to_numpy(float)
    rows["p_base"], rows["mu_base"], _ = k._with_features(base, k.two_part_p_over, rows, pt, fb)
    rows["p_leash"], rows["mu_leash"], _ = k._with_features(feats, k.two_part_p_over, rows, pt, fl)
    rows["game_date"] = pd.to_datetime(rows.game_date)
    rows["exit"] = pd.cut(rows.last_inn, [0, 4, 6, 20], labels=["4th or earlier", "5th-6th", "7th or later"]).astype(str)
    out = []
    windows = {"2025 (criteria 1-2)": rows.season.eq(2025),
               "2026 Apr-Jul (criterion 3)": rows.game_date.between("2026-03-01", "2026-07-31"),
               "2026 Aug-Sep": rows.game_date.between("2026-08-01", "2026-09-30")}
    for name, w in windows.items():
        for grp in ("all", "4th or earlier", "5th-6th", "7th or later"):
            g = rows[w & (rows.exit.eq(grp) if grp != "all" else True)]
            if g.empty:
                continue
            y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
            lm, lb, ll = k.log_loss(g.market_p_over, y), k.log_loss(g.p_base, y), k.log_loss(g.p_leash, y)
            out.append({"window": name, "starter_left": grp, "rows": int(len(g)),
                        "base_minus_market_x1000": round(1e3 * float((lb - lm).mean()), 2),
                        "leash_minus_market_x1000": round(1e3 * float((ll - lm).mean()), 2),
                        "leash_ci95": [round(1e3 * c, 2) for c in k.clustered(ll - lm, dates)],
                        "leash_minus_base_x1000": round(1e3 * float((ll - lb).mean()), 2),
                        "leash_minus_base_ci95": [round(1e3 * c, 2) for c in k.clustered(ll - lb, dates)],
                        "bf_actual": round(float(g.bf.mean()), 2), "bf_base": round(float(g.mu_base.mean()), 2),
                        "bf_leash": round(float(g.mu_leash.mean()), 2),
                        "bf_mae_base": round(float((g.bf - g.mu_base).abs().mean()), 3),
                        "bf_mae_leash": round(float((g.bf - g.mu_leash).abs().mean()), 3)})
    cov = starts[starts.season.ge(2025)]
    res = {"coverage_2025_2026": {c: round(float(cov[c].notna().mean()), 3) for c in LEASH},
           "train_starts": int(len(train)), "grades_main_lines": out}
    rows[["game_pk", "pitcher", "game_date", "point", "y", "market_p_over", "p_base", "p_leash", "mu_base", "mu_leash",
          "bf", "last_inn"]].to_csv(OUT / "rows.csv.gz", index=False)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    for r in out:
        print(r["window"][:12], f'{r["starter_left"]:<15}', r["rows"], r["base_minus_market_x1000"], r["leash_minus_market_x1000"],
              r["leash_ci95"], "chg", r["leash_minus_base_x1000"], r["leash_minus_base_ci95"],
              "bf", r["bf_actual"], r["bf_base"], r["bf_leash"], "mae", r["bf_mae_base"], r["bf_mae_leash"])
    print(json.dumps(res["coverage_2025_2026"]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
