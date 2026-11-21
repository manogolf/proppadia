#!/usr/bin/env python3
"""Hits allowed: fixing the model's high level (MLB 2027 off-season, 2026-11-21).

Research only, read-only. Operator 2026-11-21: "late season is playoff race and possibly end of a player
contract. fix level." The walk-forward hits model predicts about 0.08 hits per start too many (hit
rate about 2% above the market's), most in September (+0.24 / +0.29 hits in 2024 / 2025). Inputs
added to the hit-rate part, all strictly before the game:

  calendar    day of season; the league's hits per plate appearance season to date;
  race        each team's win percentage to date and games left (fielding team and opponent);
  newcomers   share of the opposing nine with under 100 MLB plate appearances this season plus last
              (call-ups, teams playing prospects); and the opponent hit rates recomputed with a
              newcomer prior: batters with little history shrink toward what such batters actually hit
              (estimated on 2022-23 only), not the league average.

  relative    (added 2026-11-21 after the first run left the bias in place: the excess is in the hit
              rate, and starters' hits per batter faced moved 0.224 / 0.228 / 0.2235 / 0.2233 / 0.221 in
              2022-26 -- the 2023 shift-ban season is in every fit) the hit-rate target as a ratio to the
              league's starter hit rate to date (strictly before the game; the previous season's full
              rate weighted as 20,000 batters early on), scaled back by it at prediction.

Variants: base (the hits model), + calendar, + race, + newcomers, + all, relative, relative + calendar. Walk-forward with the hits
model's chosen settings (2024 <- 2022-23, 2025 <- 2022-24, 2026 <- 2022-25); graded on main hits lines
(no calibration layer), with the predicted-minus-actual hits by month.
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
_spec = importlib.util.spec_from_file_location("hm", ROOT / "backend/mlb/scripts/research_mlb_pitcher_hits_allowed_model.py")
hm = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(hm)
k, wf, pat = hm.k, hm.wf, hm.pat
OUT = hm.OUT / "level_fix"
CAL = ["season_day", "league_h_pa_std"]
RACE = ["fld_win_pct", "fld_games_left", "opp_win_pct", "opp_games_left"]
NEW = ["opp_newcomer_share", "opp_h_pa_newprior", "opp_xh_pa_newprior"]
CHOSEN = "2 leaves (additive), 400/leaf, lr 0.05"


def calendar_inputs(pa: pd.DataFrame) -> pd.DataFrame:
    d = pa.groupby(["season", "game_date"]).agg(h=("h", "sum"), n=("h", "size")).reset_index().sort_values("game_date")
    g = d.groupby("season")
    d["league_h_pa_std"] = (g.h.cumsum() - d.h) / (g.n.cumsum() - d.n).replace(0, np.nan)
    d["season_day"] = (d.game_date - g.game_date.transform("min")).dt.days
    d["league_h_pa_std"] = d.league_h_pa_std.fillna(d.season.map(pa.groupby("season").h.mean().shift(1)))
    return d[["game_date", "league_h_pa_std", "season_day"]]


def race_inputs() -> pd.DataFrame:
    pa = k.parts("plate_appearances", ["game_pk", "game_date", "game_type", "home_team", "away_team", "post_home_score", "post_away_score"])
    pa = pa[pa.game_type.eq("R")].copy()
    for c in ("post_home_score", "post_away_score"):
        pa[c] = pd.to_numeric(pa[c], errors="coerce")
    g = pa.groupby("game_pk").agg(game_date=("game_date", "first"), home=("home_team", "first"), away=("away_team", "first"),
                                  hs=("post_home_score", "max"), as_=("post_away_score", "max")).reset_index()
    g["game_date"] = pd.to_datetime(g.game_date)
    g["season"] = g.game_date.dt.year
    t = pd.concat([g.assign(team=g.home, win=(g.hs > g.as_).astype(float))[["season", "game_date", "game_pk", "team", "win"]],
                   g.assign(team=g.away, win=(g.as_ > g.hs).astype(float))[["season", "game_date", "game_pk", "team", "win"]]])
    day = t.groupby(["team", "season", "game_date"]).agg(w=("win", "sum"), n=("win", "size")).reset_index().sort_values("game_date")
    gd = day.groupby(["team", "season"])
    day["w_c"], day["n_c"] = gd.w.cumsum() - day.w, gd.n.cumsum() - day.n
    day["win_pct"] = (day.w_c + 10) / (day.n_c + 20)                        # shrunk toward .500 early
    sched = t.groupby(["team", "season"]).size().rename("total").reset_index()
    day = day.merge(sched, on=["team", "season"])
    day["games_left"] = day.total - day.n_c
    return day[["team", "game_date", "win_pct", "games_left"]]


def newcomer_inputs(pa: pd.DataFrame, starts: pd.DataFrame) -> pd.DataFrame:
    # batter MLB PA before each date: this season to date + all of last season
    b = pa.groupby(["batter", "season", "game_date"]).size().rename("n").reset_index().sort_values(["batter", "game_date"])
    b["cur"] = b.groupby(["batter", "season"]).n.cumsum() - b.n
    last = b.groupby(["batter", "season"]).n.sum().rename("last_pa").reset_index()
    last["season"] += 1
    b = b.merge(last, on=["batter", "season"], how="left").fillna({"last_pa": 0})
    b["exp_pa"] = b.cur + b.last_pa
    # empirical newcomer rates (under 100 PA of history), estimated on 2022-23 only
    pa2 = pa.merge(b[["batter", "game_date", "exp_pa"]], on=["batter", "game_date"], how="left")
    early = pa2[pa2.season.between(2022, 2023) & pa2.exp_pa.lt(100)]
    prior = {"h": float(early.h.mean()), "xh": float(early.xh.mean())}
    lineup = (pa.sort_values("at_bat_number").drop_duplicates(["game_pk", "fielding_home", "batter"])
              .groupby(["game_pk", "fielding_home"]).head(9))
    lineup = lineup.assign(order=lineup.groupby(["game_pk", "fielding_home"]).cumcount())
    st = starts[["game_pk", "fielding_home", "throws", "game_date"]].rename(columns={"throws": "hand"}).copy()
    st["game_date"] = pd.to_datetime(st.game_date)
    lineup = lineup[["game_pk", "fielding_home", "batter", "order", "game_date"]].merge(st, on=["game_pk", "fielding_home", "game_date"])
    lineup = lineup.merge(b[["batter", "game_date", "exp_pa"]], on=["batter", "game_date"], how="left").fillna({"exp_pa": 0})
    for col in ("h", "xh"):
        r = pat.batter_rates(pa, col, prior[col]).rename(columns={"p_throws": "hand"})
        lineup = lineup.merge(r, on=["batter", "hand", "game_date"], how="left")
        lineup[col] = lineup[col].fillna(prior[col])
    lineup["w"] = k.ORDER_W[lineup.order.clip(0, 8).to_numpy()]
    lineup["new"] = lineup.exp_pa.lt(100).astype(float)
    lineup["wh"], lineup["wx"] = lineup.w * lineup.h, lineup.w * lineup.xh
    gl = lineup.groupby(["game_pk", "fielding_home"])
    return pd.DataFrame({"opp_newcomer_share": gl.new.mean(), "opp_h_pa_newprior": gl.wh.sum() / gl.w.sum(),
                         "opp_xh_pa_newprior": gl.wx.sum() / gl.w.sum()}).reset_index(), prior


def league_starter_rate(starts: pd.DataFrame) -> pd.Series:
    """Starters' hits per batter faced, league-wide, before each date (previous season as a 20,000-batter prior)."""
    x = starts[starts.hits.notna()].groupby(["season", "game_date"]).agg(h=("hits", "sum"), b=("bf", "sum")).reset_index().sort_values("game_date")
    g = x.groupby("season")
    x["h_c"], x["b_c"] = g.h.cumsum() - x.h, g.b.cumsum() - x.b
    full = x.groupby("season")[["h", "b"]].sum()
    prev = (full.h / full.b).shift(1)
    x["prev"] = x.season.map(prev).fillna(float(full.h.sum() / full.b.sum()))
    x["league_ref"] = (x.h_c + x.prev * 20000) / (x.b_c + 20000)
    return starts[["game_date"]].merge(x[["game_date", "league_ref"]], on="game_date", how="left").league_ref.to_numpy()


def fit_relative(train, feats, setting):
    from sklearn.ensemble import HistGradientBoostingRegressor
    k.KW = dict(loss="poisson", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
    k.RATE_KW = dict(loss="squared_error", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
    bf_model, _, edges, spread = k._with_features(hm.BASE, k.fit_two_part, train)
    rate = HistGradientBoostingRegressor(loss="squared_error", **setting, **wf.COMMON).fit(
        train[feats].astype(float).to_numpy(), (train.hits / train.bf / train.league_ref).to_numpy(), sample_weight=train.bf.to_numpy(float))
    return bf_model, rate, edges, spread


def p_over_relative(frame, parts_, feats):
    from scipy.stats import binom
    bf_model, rate, edges, spread = parts_
    mu = bf_model.predict(frame[hm.BASE].astype(float).to_numpy())
    p = np.clip(rate.predict(frame[feats].astype(float).to_numpy()) * frame.league_ref.to_numpy(), 0.05, 0.6)
    bf = np.clip(np.rint(mu[:, None] + spread[np.searchsorted(edges, mu)]), 1, 40)
    return binom.sf(np.floor(frame.point.to_numpy(float))[:, None], bf, p[:, None]).mean(axis=1), mu, p


def build() -> tuple[pd.DataFrame, pd.DataFrame, dict]:
    """Starts with every input above, the hits market rows (main lines 2024-26) and the newcomer prior."""
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    starts, _ = hm.milb.add_minor_league_inputs(starts)
    pa = hm.plate_appearances()
    hi = hm.pitcher_hit_inputs(pa)
    hi["pitcher"] = hi.pitcher.astype("int64")
    starts = starts.merge(hi, on=["game_pk", "pitcher"], how="left")
    opp, park, dfn = hm.context_inputs(pa, starts)
    games = k.parts("games", ["game_pk", "away_team"]).drop_duplicates("game_pk")
    starts = starts.merge(opp, on=["game_pk", "fielding_home"], how="left").merge(games, on="game_pk", how="left")
    starts = starts.merge(park, on=["home_team", "season"], how="left")
    starts["team_fld"] = np.where(starts.fielding_home, starts.home_team, starts.away_team)
    starts["team_opp"] = np.where(starts.fielding_home, starts.away_team, starts.home_team)
    starts["game_date"] = pd.to_datetime(starts.game_date)
    starts = starts.merge(dfn, on=["team_fld", "game_date"], how="left")
    starts = starts.merge(calendar_inputs(pa), on="game_date", how="left")
    race = race_inputs()
    starts = starts.merge(race.rename(columns={"team": "team_fld", "win_pct": "fld_win_pct", "games_left": "fld_games_left"}),
                          on=["team_fld", "game_date"], how="left")
    starts = starts.merge(race.rename(columns={"team": "team_opp", "win_pct": "opp_win_pct", "games_left": "opp_games_left"}),
                          on=["team_opp", "game_date"], how="left")
    nw, prior = newcomer_inputs(pa, starts)
    starts = starts.merge(nw, on=["game_pk", "fielding_home"], how="left")
    ok = starts.k_bf_shrunk.notna() & starts.hits.notna()
    starts["league_ref"] = league_starter_rate(starts)
    mk = k.market_rows("pitcher_hits_allowed")
    mk = mk[mk.pitcher.notna()].copy()
    mk["pitcher"] = mk.pitcher.astype("int64")
    mk["game_date"] = pd.to_datetime(mk.game_date)
    mk = mk[mk.books.eq(mk.groupby(["game_date", "pitcher"]).books.transform("max"))].drop_duplicates(["game_date", "pitcher"])
    allf = sorted(set(hm.BASE + hm.HIT + CAL + RACE + NEW))
    rows = mk.merge(starts[["game_pk", "game_date", "pitcher", "season", "hits", "bf", "league_ref"] + allf], on=["game_date", "pitcher"], how="inner")
    rows = rows[rows.season.isin([2024, 2025, 2026]) & rows.hits.notna()].reset_index(drop=True)
    rows["y"] = (rows.hits > rows.point).astype(float)
    return starts, rows, prior


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    starts, rows, prior = build()
    ok = starts.k_bf_shrunk.notna() & starts.hits.notna()
    base = hm.BASE + hm.HIT
    variants = {"base": base, "+ calendar": base + CAL, "+ race": base + RACE, "+ newcomers": base + NEW, "+ all": base + CAL + RACE + NEW,
                "relative": base, "relative + calendar": base + CAL}
    cov = starts[starts.season.ge(2024)]
    res = {"newcomer_prior_2022_23": prior, "coverage_2024_2026": {c: round(float(cov[c].notna().mean()), 3) for c in CAL + RACE + NEW},
           "grades": [], "bias_by_month": {}}
    print(json.dumps({"newcomer_prior": prior, "coverage": res["coverage_2024_2026"]}), flush=True)
    for v, feats in variants.items():
        col = "p_" + v
        for s in (2024, 2025, 2026):
            tr = starts[ok & starts.season.between(2022, s - 1)]
            rel = v.startswith("relative")
            parts_ = (fit_relative if rel else hm.fit)(tr, feats, hm.SETTINGS[CHOSEN])
            m = rows.season.eq(s)
            p, mu, pr = (p_over_relative if rel else hm.p_over)(rows[m], parts_, feats)
            rows.loc[m, col], rows.loc[m, "eh_" + v] = p, mu * pr
        row = {"variant": v}
        for s in (2024, 2025, 2026, "2025-2026"):
            g = rows[rows.season.eq(s)] if s != "2025-2026" else rows[rows.season.isin([2025, 2026])]
            y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
            d = k.log_loss(g[col], y) - k.log_loss(g.market_p_over, y)
            db = k.log_loss(g[col], y) - k.log_loss(g["p_base"], y)
            row[str(s)] = {"minus_market_x1000": round(1e3 * float(d.mean()), 2), "ci95": [round(1e3 * c, 2) for c in k.clustered(d, dates)],
                           "minus_base_x1000": round(1e3 * float(db.mean()), 2), "vs_base_ci95": [round(1e3 * c, 2) for c in k.clustered(db, dates)],
                           "pred_minus_actual_hits": round(float((g["eh_" + v] - g.hits).mean()), 3),
                           "mean_p_minus_over_rate": round(float(g[col].mean() - y.mean()), 4)}
        res["grades"].append(row)
        rows["month"] = rows.game_date.dt.month.clip(4, 9)
        res["bias_by_month"][v] = rows.assign(e=rows["eh_" + v] - rows.hits).pivot_table(index="month", columns="season", values="e").round(3).to_dict()
        print(f"{v:<12} " + " | ".join(f"{s} {row[s]['minus_market_x1000']:+6.2f} (vs base {row[s]['minus_base_x1000']:+5.2f} {row[s]['vs_base_ci95']}, "
                                      f"bias {row[s]['pred_minus_actual_hits']:+.3f})" for s in ("2024", "2025", "2026", "2025-2026")), flush=True)
    sept = {v: {s: res["bias_by_month"][v].get(s, {}).get(9) for s in (2024, 2025, 2026)} for v in variants}
    print("September bias (pred - actual hits):", json.dumps(sept), flush=True)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
