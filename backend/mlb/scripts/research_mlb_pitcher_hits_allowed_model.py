#!/usr/bin/env python3
"""Starter hits allowed: two-part walk-forward model vs the market (MLB 2027 off-season, 2026-11-21).

Research only, read-only. Operator 2026-11-21: "Start hits allowed" (hits-allowed lines are held for full
seasons 2024-2026; the outs build waits for its line backfill). Same structure as the adopted strikeout
candidate: hits = batters faced x hits per batter faced.

  batters faced   the strikeout candidate's workload part, unchanged (chosen settings, its inputs);
  hit rate        HGB regression on hits / batters faced, weighted by batters faced, with the strikeout
                  candidate's inputs plus, all strictly before the game:
    pitcher       season-to-date (all appearances), last-5-start and previous-season hits per batter
                  faced; hits per ball in play; expected hits per ball in play (Statcast xBA on
                  contact); hard-hit (95+ mph) and ground-ball share of contact; home runs and walks
                  plus hit-by-pitch per batter faced; a shrunk hits per batter faced (season + half
                  the previous season, 120 batters at the league rate);
    lineup        the opposing nine's hits per plate appearance and expected hits per plate
                  appearance (xBA on contact, 0 otherwise) vs the pitcher's hand, the opponent
                  strikeout-rate recipe (order-weighted);
    park          hits per plate appearance at the park vs the league, mean of up to three previous
                  seasons;
    defense       the fielding team's hits minus expected hits per ball in play (home runs excluded),
                  season to date plus half the previous season, shrunk over 1,500 balls in play.
  distribution    binomial given batters faced over the workload part's spread (as the strikeout
                  candidate before any blend).

Walk-forward: 2024 <- 2022-23 (selects the hit-rate settings on hits deviance), 2025 <- 2022-24,
2026 <- 2022-25. Graded on main hits-allowed lines (2+ books, no-vig, hold <= 1.15; no calibration
layer), all starts and regular starts (the books post an outs line; held for 2024 Aug-Sep, 2025
Jul-Sep, 2026 all).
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
pat = _load("pat", "research_mlb_strikeout_lineup_patience.py")
ws = _load("ws", "research_mlb_strikeout_workload_split.py")
k = wf.k
OUT = ROOT / "artifacts/analysis/model_development/mlb_pitcher_hits_allowed_model/2026-11-21"
BASE = wf.FEATS + milb.MILB_FEATURES
HIT = ["h_bf_season", "h_bf_l5", "h_bf_prior", "h_bf_shrunk", "h_bip_season", "h_bip_prior", "xh_bip_season", "xh_bip_l5",
       "xh_bip_prior", "hard_season", "hard_prior", "gb_season", "gb_prior", "hr_bf_season", "hr_bf_prior", "bb_bf_season",
       "opp_h_pa", "opp_xh_pa", "park_h_factor", "def_h_minus_xh"]
LEAGUE_H = 0.215
SETTINGS = {
    "7 leaves, 200/leaf, lr 0.03 (strikeout choice)": wf.SETTINGS[wf.CHOSEN],
    "4 leaves, 400/leaf, lr 0.03": dict(max_leaf_nodes=4, learning_rate=0.03, max_iter=300, min_samples_leaf=400, l2_regularization=10.0),
    "7 leaves, 400/leaf, lr 0.02": dict(max_leaf_nodes=7, learning_rate=0.02, max_iter=300, min_samples_leaf=400, l2_regularization=20.0),
    "15 leaves, 200/leaf, lr 0.03": dict(max_leaf_nodes=15, learning_rate=0.03, max_iter=300, min_samples_leaf=200, l2_regularization=10.0),
    "2 leaves (additive), 400/leaf, lr 0.05": dict(max_leaf_nodes=2, learning_rate=0.05, max_iter=500, min_samples_leaf=400, l2_regularization=10.0),
}


def plate_appearances() -> pd.DataFrame:
    pa = k.parts("plate_appearances", ["game_pk", "game_date", "game_type", "batter", "pitcher", "p_throws", "inning_topbot",
                                       "home_team", "away_team", "at_bat_number", "hit", "home_run", "walk", "hit_by_pitch",
                                       "strikeout", "events", "bb_type", "launch_speed", "estimated_ba_using_speedangle"])
    pa = pa[pa.game_type.eq("R")].copy()
    pa["game_date"] = pd.to_datetime(pa.game_date)
    pa["season"] = pa.game_date.dt.year
    pa["fielding_home"] = pa.inning_topbot.eq("Top")
    n = lambda c: pd.to_numeric(pa[c], errors="coerce").fillna(0)  # noqa: E731
    pa["h"], pa["hr"] = n("hit"), n("home_run")
    pa["bbx"] = n("walk") + n("hit_by_pitch")
    pa["contact"] = pa.bb_type.notna().astype(float)
    pa["bip"] = (pa.contact.eq(1) & pa.hr.eq(0)).astype(float)
    xba = pd.to_numeric(pa.estimated_ba_using_speedangle, errors="coerce")
    pa["xh"] = np.where(pa.contact.eq(1), xba.fillna(pa.h), 0.0)
    pa["xh_bip"] = np.where(pa.bip.eq(1), pa.xh, 0.0)
    pa["h_bip"] = np.where(pa.bip.eq(1), pa.h, 0.0)
    pa["hard"] = (pd.to_numeric(pa.launch_speed, errors="coerce").ge(95) & pa.contact.eq(1)).astype(float)
    pa["gb"] = pa.bb_type.eq("ground_ball").astype(float)
    pa["team_fld"] = np.where(pa.fielding_home, pa.home_team, pa.away_team)
    return pa


def pitcher_hit_inputs(pa: pd.DataFrame) -> pd.DataFrame:
    first = pa.sort_values("at_bat_number").groupby(["game_pk", "inning_topbot"]).pitcher.first().rename("starter").reset_index()
    pa = pa.merge(first, on=["game_pk", "inning_topbot"])
    g = pa.groupby(["game_pk", "pitcher"]).agg(game_date=("game_date", "first"), season=("season", "first"), bf=("h", "size"),
                                               h=("h", "sum"), hr=("hr", "sum"), bbx=("bbx", "sum"), contact=("contact", "sum"),
                                               bip=("bip", "sum"), xh_bip=("xh_bip", "sum"), h_bip=("h_bip", "sum"),
                                               hard=("hard", "sum"), gb=("gb", "sum"), is_start=("starter", "first")).reset_index()
    g["is_start"] = g.pitcher.eq(g.is_start)
    g = g.sort_values(["pitcher", "game_date", "game_pk"])
    cols = ["bf", "h", "hr", "bbx", "contact", "bip", "xh_bip", "h_bip", "hard", "gb"]
    gs = g.groupby(["pitcher", "season"], sort=False)
    for c in cols:
        g[c + "_c"] = gs[c].cumsum() - g[c]
    s = g[g.is_start].copy()
    gst = s.groupby("pitcher", sort=False)
    roll = lambda c: gst[c].transform(lambda x: x.shift(1).rolling(5, min_periods=3).sum())  # noqa: E731
    s["h_bf_l5"] = roll("h") / roll("bf")
    s["xh_bip_l5"] = roll("xh_bip") / roll("bip")
    z = lambda a, b: a / b.replace(0, np.nan)  # noqa: E731
    s["h_bf_season"], s["h_bip_season"], s["xh_bip_season"] = z(s.h_c, s.bf_c), z(s.h_bip_c, s.bip_c), z(s.xh_bip_c, s.bip_c)
    s["hard_season"], s["gb_season"] = z(s.hard_c, s.contact_c), z(s.gb_c, s.contact_c)
    s["hr_bf_season"], s["bb_bf_season"] = z(s.hr_c, s.bf_c), z(s.bbx_c, s.bf_c)
    p = g.groupby(["pitcher", "season"])[cols].sum().reset_index()
    p["season"] += 1
    p = p.rename(columns={c: c + "_p" for c in cols})
    s = s.merge(p, on=["pitcher", "season"], how="left")
    s["h_bf_prior"], s["h_bip_prior"], s["xh_bip_prior"] = z(s.h_p, s.bf_p), z(s.h_bip_p, s.bip_p), z(s.xh_bip_p, s.bip_p)
    s["hard_prior"], s["gb_prior"], s["hr_bf_prior"] = z(s.hard_p, s.contact_p), z(s.gb_p, s.contact_p), z(s.hr_p, s.bf_p)
    s["h_bf_shrunk"] = (s.h_c + 0.5 * s.h_p.fillna(0) + LEAGUE_H * 120) / (s.bf_c + 0.5 * s.bf_p.fillna(0) + 120)
    tgt = s[["game_pk", "pitcher", "bf", "h"]].rename(columns={"bf": "bf_h", "h": "hits"})
    return s[["game_pk", "pitcher"] + [c for c in HIT if c in s.columns]].merge(tgt, on=["game_pk", "pitcher"])


def context_inputs(pa: pd.DataFrame, starts: pd.DataFrame) -> pd.DataFrame:
    lineup = (pa.sort_values("at_bat_number").drop_duplicates(["game_pk", "fielding_home", "batter"])
              .groupby(["game_pk", "fielding_home"]).head(9))
    lineup = lineup.assign(order=lineup.groupby(["game_pk", "fielding_home"]).cumcount())
    st = starts[["game_pk", "fielding_home", "throws", "game_date"]].rename(columns={"throws": "hand"}).copy()
    st["game_date"] = pd.to_datetime(st.game_date)
    lineup = lineup[["game_pk", "fielding_home", "batter", "order", "game_date"]].merge(st, on=["game_pk", "fielding_home", "game_date"])
    for col in ("h", "xh"):
        lg = float(pa[col].mean())
        r = pat.batter_rates(pa, col, lg).rename(columns={"p_throws": "hand"})
        lineup = lineup.merge(r, on=["batter", "hand", "game_date"], how="left")
        lineup[col] = lineup[col].fillna(lg)
    lineup["w"] = k.ORDER_W[lineup.order.clip(0, 8).to_numpy()]
    lineup["wh"], lineup["wx"] = lineup.w * lineup.h, lineup.w * lineup.xh
    gl = lineup.groupby(["game_pk", "fielding_home"])
    opp = pd.DataFrame({"opp_h_pa": gl.wh.sum() / gl.w.sum(), "opp_xh_pa": gl.wx.sum() / gl.w.sum()}).reset_index()
    # park hits per PA vs league, mean of up to three previous seasons
    pk = pa.groupby(["home_team", "season"]).h.mean().rename("ph").reset_index()
    pk["pf"] = pk.ph / pk.season.map(pa.groupby("season").h.mean())
    park = pd.concat([pk[pk.season.between(s - 3, s - 1)].groupby("home_team").pf.mean().rename("park_h_factor").reset_index().assign(season=s)
                      for s in range(pk.season.min() + 1, pk.season.max() + 2)], ignore_index=True)
    # defense: fielding team's hits minus expected hits per ball in play, season to date + half last season
    d = pa[pa.bip.eq(1)].groupby(["team_fld", "season", "game_date"]).agg(dh=("h", "sum"), dx=("xh", "sum"), n=("bip", "sum")).reset_index()
    d = d.sort_values("game_date")
    gd = d.groupby(["team_fld", "season"])
    for c in ("dh", "dx", "n"):
        d[c + "_c"] = gd[c].cumsum() - d[c]
    last = d.groupby(["team_fld", "season"])[["dh", "dx", "n"]].sum().reset_index()
    last["season"] += 1
    d = d.merge(last.rename(columns={"dh": "dh_p", "dx": "dx_p", "n": "n_p"}), on=["team_fld", "season"], how="left").fillna(0)
    d["def_h_minus_xh"] = ((d.dh_c - d.dx_c) + 0.5 * (d.dh_p - d.dx_p)) / (d.n_c + 0.5 * d.n_p + 1500)
    return opp, park, d[["team_fld", "game_date", "def_h_minus_xh"]]


def fit(train, feats_rate, rate_setting):
    from sklearn.ensemble import HistGradientBoostingRegressor
    k.KW = dict(loss="poisson", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
    k.RATE_KW = dict(loss="squared_error", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
    bf_model, _, edges, spread = k._with_features(BASE, k.fit_two_part, train)
    rate = HistGradientBoostingRegressor(loss="squared_error", **rate_setting, **wf.COMMON).fit(
        train[feats_rate].astype(float).to_numpy(), (train.hits / train.bf).to_numpy(), sample_weight=train.bf.to_numpy(float))
    return bf_model, rate, edges, spread


def p_over(frame, parts_, feats_rate):
    bf_model, rate, edges, spread = parts_
    mu = bf_model.predict(frame[BASE].astype(float).to_numpy())
    p = np.clip(rate.predict(frame[feats_rate].astype(float).to_numpy()), 0.05, 0.6)
    bf = np.clip(np.rint(mu[:, None] + spread[np.searchsorted(edges, mu)]), 1, 40)
    return binom.sf(np.floor(frame.point.to_numpy(float))[:, None], bf, p[:, None]).mean(axis=1), mu, p


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    starts, _ = milb.add_minor_league_inputs(starts)
    pa = plate_appearances()
    hi = pitcher_hit_inputs(pa)
    hi["pitcher"] = hi.pitcher.astype("int64")
    starts = starts.merge(hi, on=["game_pk", "pitcher"], how="left")
    opp, park, dfn = context_inputs(pa, starts)
    games = k.parts("games", ["game_pk", "away_team"]).drop_duplicates("game_pk")
    starts = starts.merge(opp, on=["game_pk", "fielding_home"], how="left").merge(games, on="game_pk", how="left")
    starts = starts.merge(park, on=["home_team", "season"], how="left")
    starts["team_fld"] = np.where(starts.fielding_home, starts.home_team, starts.away_team)
    starts["game_date"] = pd.to_datetime(starts.game_date)
    starts = starts.merge(dfn, on=["team_fld", "game_date"], how="left")
    assert (starts.bf_h.dropna() == starts.bf[starts.bf_h.notna()]).mean() > 0.999, "hits batters faced must match the strikeout starts"
    ok = starts.k_bf_shrunk.notna() & starts.hits.notna()
    feats = BASE + HIT
    res = {"coverage_2024_2026": {c: round(float(starts[starts.season.ge(2024)][c].notna().mean()), 3) for c in HIT},
           "mean_hits_by_season": starts[ok].groupby("season").hits.mean().round(3).to_dict(), "selection_2024": [], "grades": []}
    print(json.dumps(res["coverage_2024_2026"]), flush=True)
    # settings for the hit-rate part, chosen on 2024 deviance of hits (actual batters faced)
    from sklearn.ensemble import HistGradientBoostingRegressor
    tr24, te24 = starts[ok & starts.season.between(2022, 2023)], starts[ok & starts.season.eq(2024)]
    best, best_dev = None, np.inf
    for name, st in SETTINGS.items():
        m = HistGradientBoostingRegressor(loss="squared_error", **st, **wf.COMMON).fit(
            tr24[feats].astype(float).to_numpy(), (tr24.hits / tr24.bf).to_numpy(), sample_weight=tr24.bf.to_numpy(float))
        p = np.clip(m.predict(te24[feats].astype(float).to_numpy()), 1e-4, 1 - 1e-4)
        dv = -float(np.mean(te24.hits * np.log(p) + (te24.bf - te24.hits) * np.log(1 - p)))
        res["selection_2024"].append({"settings": name, "deviance_per_start": round(dv, 5)})
        print(f"2024 select | {name:<48} deviance {dv:.5f}", flush=True)
        if dv < best_dev:
            best, best_dev = name, dv
    res["chosen"] = best
    # market rows: main hits-allowed lines; regular-start flag from the outs lines
    mk = k.market_rows("pitcher_hits_allowed")
    mk = mk[mk.pitcher.notna()].copy()
    mk["pitcher"] = mk.pitcher.astype("int64")
    mk["game_date"] = pd.to_datetime(mk.game_date)
    mk = mk[mk.books.eq(mk.groupby(["game_date", "pitcher"]).books.transform("max"))].drop_duplicates(["game_date", "pitcher"])
    ol = ws.main_lines(k.market_rows("pitcher_outs"))[["game_date", "pitcher"]].assign(regular=True)
    ol["game_date"] = pd.to_datetime(ol.game_date)
    rows = mk.merge(starts[["game_pk", "game_date", "pitcher", "season", "hits", "bf"] + feats], on=["game_date", "pitcher"], how="inner")
    rows = rows.merge(ol, on=["game_date", "pitcher"], how="left").fillna({"regular": False})
    rows = rows[rows.season.isin([2024, 2025, 2026]) & rows.hits.notna()].reset_index(drop=True)
    rows["y"] = (rows.hits > rows.point).astype(float)
    for col, setting in (("p_chosen", SETTINGS[best]), ("p_base_rate", None)):
        rows[col] = np.nan
        f_rate = feats if setting is not None else BASE
        st = setting if setting is not None else SETTINGS[best]
        for s in (2024, 2025, 2026):
            tr = starts[ok & starts.season.between(2022, s - 1)]
            parts_ = fit(tr, f_rate, st)
            m = rows.season.eq(s)
            p, mu, pr = p_over(rows[m], parts_, f_rate)
            rows.loc[m, col] = p
            if col == "p_chosen":
                rows.loc[m, "mu"], rows.loc[m, "rate"] = mu, pr
    for s in (2024, 2025, 2026, "2025-2026"):
        for grp in ("all", "regular starts"):
            g = rows[rows.season.eq(s)] if s != "2025-2026" else rows[rows.season.isin([2025, 2026])]
            if grp != "all":
                g = g[g.regular]
            y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
            lm = k.log_loss(g.market_p_over, y)
            r = {"season": s, "starts": grp, "rows": int(len(g)), "over_rate": round(float(y.mean()), 3),
                 "market_mean_p": round(float(g.market_p_over.mean()), 3), "model_mean_p": round(float(g.p_chosen.mean()), 3)}
            for col in ("p_chosen", "p_base_rate"):
                d = k.log_loss(g[col], y) - lm
                r[col] = {"minus_market_x1000": round(1e3 * float(d.mean()), 2), "ci95": [round(1e3 * c, 2) for c in k.clustered(d, dates)]}
            res["grades"].append(r)
            print(f"{s!s:<10} {grp:<15} n {r['rows']:5d} over {r['over_rate']} mkt {r['market_mean_p']} model {r['model_mean_p']} | "
                  f"hits model {r['p_chosen']['minus_market_x1000']:+6.2f} {r['p_chosen']['ci95']} | without hit inputs "
                  f"{r['p_base_rate']['minus_market_x1000']:+6.2f}", flush=True)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    rows.drop(columns=feats).to_csv(OUT / "rows.csv.gz", index=False)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
