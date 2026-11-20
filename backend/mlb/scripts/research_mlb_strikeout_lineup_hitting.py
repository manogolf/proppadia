#!/usr/bin/env python3
"""Opposing lineup hitting quality and park for the strikeout model (MLB 2027 off-season, 2026-11-20).

Research only, read-only. Operator 2026-11-20: "opposing lineup hitting quality is a matchup item,
test" and "look at pitchers parks". The source analysis found the market's game-to-game workload view
moves with the opposing offense (strong lineups end starts sooner), which the model lacks: its opponent
inputs are strikeout rates. Inputs, strictly before the game:

  opp_woba, opp_xwoba   the opposing starting nine's wOBA and expected wOBA (Statcast xwOBA on balls in
                        play, actual wOBA value otherwise) against the pitcher's hand, each batter's
                        season to date plus half last season shrunk over 120 PA (the recipe of the
                        opponent strikeout rate), batting-order weighted; plus unweighted means;
  park_woba_factor      the game park's wOBA relative to the league, mean of up to three previous
                        seasons (pitcher's parks below 1);
  home_park_factor      the same for the pitcher's own home park (his history is played half there).

Model: the pitch-quality two-part model (FEATURES3 + stuff, 2022-24 training) refitted with these
inputs; graded on the same main market lines (no calibration layer): overall, where the market
expects the shortest outings, Coors Field starts and pitcher's-park starts.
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
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


k = _load("kmodel", "backend/mlb/scripts/research_mlb_pitcher_strikeouts_count_model.py")
pat = _load("patience", "backend/mlb/scripts/research_mlb_strikeout_lineup_patience.py")
OUT = k.OUT / "lineup_hitting"
HIT = ["opp_woba", "opp_xwoba", "opp_woba_mean", "opp_xwoba_mean", "park_woba_factor", "home_park_factor"]


def hitting_inputs(starts: pd.DataFrame) -> pd.DataFrame:
    pa = k.parts("plate_appearances", ["game_pk", "game_date", "game_type", "batter", "p_throws", "inning_topbot", "home_team",
                                       "at_bat_number", "woba_value", "woba_denom", "estimated_woba_using_speedangle"])
    pa = pa[pa.game_type.eq("R")].copy()
    pa["game_date"] = pd.to_datetime(pa.game_date)
    pa["season"] = pa.game_date.dt.year
    pa["fielding_home"] = pa.inning_topbot.eq("Top")
    lineup = (pa.sort_values("at_bat_number").drop_duplicates(["game_pk", "fielding_home", "batter"])
              .groupby(["game_pk", "fielding_home"]).head(9))
    lineup = lineup.assign(order=lineup.groupby(["game_pk", "fielding_home"]).cumcount())
    pa = pa[pd.to_numeric(pa.woba_denom, errors="coerce").eq(1)].copy()
    pa["wo"] = pd.to_numeric(pa.woba_value, errors="coerce").fillna(0)
    pa["xwo"] = pd.to_numeric(pa.estimated_woba_using_speedangle, errors="coerce").fillna(pa.wo)
    lg = {"wo": float(pa.wo.mean()), "xwo": float(pa.xwo.mean())}
    st = starts[["game_pk", "fielding_home", "throws", "game_date"]].rename(columns={"throws": "hand"}).copy()
    st["game_date"] = pd.to_datetime(st.game_date)
    lineup = lineup[["game_pk", "fielding_home", "batter", "order", "game_date"]].merge(st, on=["game_pk", "fielding_home", "game_date"])
    for col in ("wo", "xwo"):
        r = pat.batter_rates(pa, col, lg[col]).rename(columns={"p_throws": "hand"})
        lineup = lineup.merge(r, on=["batter", "hand", "game_date"], how="left")
        lineup[col] = lineup[col].fillna(lg[col])
    lineup["w"] = k.ORDER_W[lineup.order.clip(0, 8).to_numpy()]
    lineup["a"], lineup["b"] = lineup.w * lineup.wo, lineup.w * lineup.xwo
    g = lineup.groupby(["game_pk", "fielding_home"])
    opp = pd.DataFrame({"opp_woba": g.a.sum() / g.w.sum(), "opp_xwoba": g.b.sum() / g.w.sum(),
                        "opp_woba_mean": g.wo.mean(), "opp_xwoba_mean": g.xwo.mean()}).reset_index()
    # Park wOBA factor, mean of up to three previous seasons.
    pk = pa.groupby(["home_team", "season"]).wo.mean().rename("pw").reset_index()
    pk["pf"] = pk.pw / pk.season.map(pa.groupby("season").wo.mean())
    rows = []
    for s in range(pk.season.min() + 1, pk.season.max() + 2):
        e = pk[pk.season.between(s - 3, s - 1)].groupby("home_team").pf.mean().rename("park_woba_factor").reset_index()
        rows.append(e.assign(season=s))
    park = pd.concat(rows, ignore_index=True)
    return opp, park


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    opp, park = hitting_inputs(starts)
    games = k.parts("games", ["game_pk", "away_team"]).drop_duplicates("game_pk")
    starts = starts.drop(columns=[c for c in HIT if c in starts]).merge(opp, on=["game_pk", "fielding_home"], how="left")
    starts = starts.merge(games, on="game_pk", how="left")
    starts["team"] = np.where(starts.fielding_home, starts.home_team, starts.away_team)
    starts = starts.merge(park, on=["home_team", "season"], how="left")
    starts = starts.merge(park.rename(columns={"home_team": "team", "park_woba_factor": "home_park_factor"}),
                          on=["team", "season"], how="left")
    base = k.FEATURES3 + k.FEATURES4_ADD
    feats = base + HIT
    train = starts[starts.k_bf_shrunk.notna() & starts.season.between(2022, 2024)]
    fb = k._with_features(base, k.fit_two_part, train)
    fh = k._with_features(feats, k.fit_two_part, train)
    mk = pd.read_csv(k.OUT / "market_rows.csv.gz")
    rows = mk[mk.main].merge(starts[["game_pk", "pitcher", "bf", "home_team", "team"] + feats], on=["game_pk", "pitcher"], how="left")
    pt = rows.point.to_numpy(float)
    rows["p_base"], rows["mu_base"], _ = k._with_features(base, k.two_part_p_over, rows, pt, fb)
    rows["p_hit"], rows["mu_hit"], _ = k._with_features(feats, k.two_part_p_over, rows, pt, fh)
    rows["game_date"] = pd.to_datetime(rows.game_date)
    w = pd.read_csv(k.OUT / "workload_split/rows.csv.gz").drop_duplicates(["game_pk", "pitcher"])[["game_pk", "pitcher", "mu_market"]]
    rows = rows.merge(w, on=["game_pk", "pitcher"], how="left")
    rows["wl_fifth"] = pd.qcut(rows.mu_market - rows.mu_base, 5, labels=False)
    out = []
    windows = {"2025 (criteria 1-2)": rows.season.eq(2025),
               "2026 Apr-Jul (criterion 3)": rows.game_date.between("2026-03-01", "2026-07-31"),
               "2026 Aug-Sep": rows.game_date.between("2026-08-01", "2026-09-30")}
    groups = {"all": True, "market expects shortest (fifth 1)": rows.wl_fifth.eq(0),
              "Rockies starters": rows.team.eq("COL"), "at Coors Field": rows.home_team.eq("COL"),
              "pitcher's parks (factor < 0.97)": rows.park_woba_factor.lt(0.97),
              "top-fifth opposing lineups": rows.opp_xwoba.ge(rows.opp_xwoba.quantile(0.8))}
    for name, wmask in windows.items():
        for grp, gm in groups.items():
            g = rows[wmask & gm]
            if g.empty:
                continue
            y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
            lm, lb, lh = k.log_loss(g.market_p_over, y), k.log_loss(g.p_base, y), k.log_loss(g.p_hit, y)
            out.append({"window": name, "starts": grp, "rows": int(len(g)),
                        "base_minus_market_x1000": round(1e3 * float((lb - lm).mean()), 2),
                        "hitting_minus_market_x1000": round(1e3 * float((lh - lm).mean()), 2),
                        "hitting_ci95": [round(1e3 * c, 2) for c in k.clustered(lh - lm, dates)],
                        "hitting_minus_base_x1000": round(1e3 * float((lh - lb).mean()), 2),
                        "hitting_minus_base_ci95": [round(1e3 * c, 2) for c in k.clustered(lh - lb, dates)],
                        "bf_actual": round(float(g.bf.mean()), 2), "bf_base": round(float(g.mu_base.mean()), 2),
                        "bf_hitting": round(float(g.mu_hit.mean()), 2),
                        "bf_market": round(float(g.mu_market.mean()), 2) if g.mu_market.notna().any() else None,
                        "bf_mae_base": round(float((g.bf - g.mu_base).abs().mean()), 3),
                        "bf_mae_hitting": round(float((g.bf - g.mu_hit).abs().mean()), 3)})
    cov = starts[starts.season.ge(2025)]
    pk26 = park[park.season.eq(2026)].sort_values("park_woba_factor")
    res = {"coverage_2025_2026": {c: round(float(cov[c].notna().mean()), 3) for c in HIT},
           "park_factors_2026_prior3": pk26.round(3).to_dict("records"), "grades_main_lines": out}
    rows[["game_pk", "pitcher", "game_date", "point", "y", "market_p_over", "p_base", "p_hit", "mu_base", "mu_hit",
          "mu_market", "bf", "team", "home_team"] + HIT].to_csv(OUT / "rows.csv.gz", index=False)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    print(json.dumps(res["coverage_2025_2026"]))
    print("2026 park factors (prior 3 seasons):", ", ".join(f"{r['home_team']} {r['park_woba_factor']:.3f}" for r in res["park_factors_2026_prior3"]))
    for r in out:
        print(r["window"][:12], f'{r["starts"][:24]:<24}', r["rows"], r["base_minus_market_x1000"], r["hitting_minus_market_x1000"],
              r["hitting_ci95"], "chg", r["hitting_minus_base_x1000"], r["hitting_minus_base_ci95"],
              "bf", r["bf_actual"], r["bf_base"], r["bf_hitting"], r["bf_market"], "mae", r["bf_mae_base"], r["bf_mae_hitting"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
