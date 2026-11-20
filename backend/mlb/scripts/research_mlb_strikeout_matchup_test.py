#!/usr/bin/env python3
"""Does the strikeout market price lineup-vs-arsenal matchups we do not? (MLB 2027 off-season, 2026-11-20)

Research only, read-only. Operator 2026-11-20: "the market has matchup awareness that we are unable
to tap ... bvp pvb was not the answer ... there will never be enough matchups"; then "Run the test".
Batter-vs-pitcher history is too thin, so the matchup is measured through pitch groups instead:

  pitch groups  fastball (FF SI FC), breaking (SL ST SV CU KC CS), offspeed (CH FS FO SC KN EP)
  batter        whiffs per pitch seen in each group, strictly before the game: season to date plus
                half the prior season, shrunk to the league group rate with 300 pitches
  pitcher       usage of each group and his expected whiff per pitch in each group (the
                pitch-quality model, fitted on earlier seasons), season to date plus half the prior
                season, strictly before the game
  per start     over the opposing starting nine (batting-order weights):
                matchup_whiff = sum_g usage_g x batter_whiff_g
                matchup_rel   = sum_g usage_g x pitcher_xwhiff_g x batter_whiff_g / league_g
                and the same lineup's league-mix expectation (sum_g league_usage_g x batter_whiff_g),
                so matchup_edge = matchup_whiff / lineup_generic measures fit to THIS arsenal.

Tests on main strikeout lines (2025 and 2026), against the stored models of
`research_mlb_pitcher_strikeouts_count_model.py` (run it first):
  1  does the market price it: regression of logit(market) - logit(model) on matchup_edge
     (with the lineup's overall K rate vs hand), date-clustered errors;
  2  does it help the model: the two-part model refitted with the matchup inputs, graded vs market;
  3  anything left: logistic of the outcome on logit(market) and matchup_edge.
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

OUT = k.OUT / "matchup_test"
GROUPS = {"FF": "fb", "SI": "fb", "FC": "fb", "SL": "br", "ST": "br", "SV": "br", "CU": "br", "KC": "br", "CS": "br",
          "CH": "off", "FS": "off", "FO": "off", "SC": "off", "KN": "off", "EP": "off"}
G = ["fb", "br", "off"]
SHRINK = 300.0
MATCHUP = ["matchup_whiff", "matchup_rel", "lineup_generic", "matchup_edge"]


def strict_prior(frame: pd.DataFrame, keys: list[str], values: list[str]) -> pd.DataFrame:
    """Season-to-date (strictly before the date) plus half the prior season, per keys + season."""
    f = frame.sort_values("game_date").copy()
    g = f.groupby(keys + ["season"], sort=False)
    for v in values:
        f[v + "_cur"] = g[v].cumsum() - f[v]
    tot = f.groupby(keys + ["season"])[values].sum().add_suffix("_prev").reset_index()
    tot["season"] += 1
    f = f.merge(tot, on=keys + ["season"], how="left")
    for v in values:
        f[v + "_sp"] = f[v + "_cur"] + 0.5 * f[v + "_prev"].fillna(0)
    return f


def batter_rates(league: pd.Series) -> pd.DataFrame:
    pt = k.parts("pitches", ["game_pk", "game_date", "game_type", "batter", "pitch_type", "description"])
    pt = pt[pt.game_type.eq("R")]
    pt["grp"] = pt.pitch_type.map(GROUPS)
    pt = pt[pt.grp.notna()]
    pt["game_date"] = pd.to_datetime(pt.game_date)
    pt["season"] = pt.game_date.dt.year
    pt["w"] = pt.description.astype(str).isin(k.WHIFFS).astype(float)
    d = pt.groupby(["batter", "grp", "season", "game_date"]).agg(n=("w", "size"), w=("w", "sum")).reset_index()
    d = strict_prior(d, ["batter", "grp"], ["n", "w"])
    lg = d.grp.map(league)
    d["rate"] = (d.w_sp + lg * SHRINK) / (d.n_sp + SHRINK)
    return d.pivot_table(index=["batter", "game_date"], columns="grp", values="rate").reset_index()


def pitcher_arsenal(pg: pd.DataFrame) -> tuple[pd.DataFrame, pd.Series, pd.Series]:
    game_season = pg.drop_duplicates("game_pk").set_index("game_pk").season
    sc = k.stuff_scores(k.stuff_pitches(), game_season, per_pitch=True)
    codes = {v: kk for kk, v in k.PITCH_CODES.items()}
    sc["grp"] = sc.ptype.map(codes).map(GROUPS)
    sc = sc[sc.grp.notna()]
    a = sc.groupby(["game_pk", "pitcher", "grp"]).agg(n=("xwhiff", "size"), x=("xwhiff", "sum")).reset_index()
    league_usage = a.groupby("grp").n.sum() / a.n.sum()
    league_x = a.groupby("grp").x.sum() / a.groupby("grp").n.sum()
    meta = pg[["game_pk", "pitcher", "game_date", "season"]].drop_duplicates()
    a = a.merge(meta, on=["game_pk", "pitcher"], how="inner")
    w = a.pivot_table(index=["game_pk", "pitcher", "game_date", "season"], columns="grp", values=["n", "x"], fill_value=0)
    w.columns = [f"{v}_{g}" for v, g in w.columns]
    w = w.reset_index()
    vals = [c for c in w.columns if c[:2] in ("n_", "x_")]
    w = strict_prior(w, ["pitcher"], vals)
    tot = sum(w[f"n_{g}_sp"] for g in G)
    out = w[["game_pk", "pitcher"]].copy()
    for g in G:
        out[f"use_{g}"] = w[f"n_{g}_sp"] / tot.replace(0, np.nan)
        out[f"px_{g}"] = (w[f"x_{g}_sp"] + league_x[g] * 50) / (w[f"n_{g}_sp"] + 50)
    return out, league_usage, league_x


def lineups(pa: pd.DataFrame) -> pd.DataFrame:
    lu = (pa.sort_values("at_bat_number").drop_duplicates(["game_pk", "fielding_home", "batter"])
          .groupby(["game_pk", "fielding_home"]).head(9))
    return lu.assign(order=lu.groupby(["game_pk", "fielding_home"]).cumcount())[["game_pk", "fielding_home", "batter", "game_date", "order"]]


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    pg, pa = k.pitcher_games()
    pg["pitcher"] = pg.pitcher.astype("int64")
    arsenal, league_usage, league_x = pitcher_arsenal(pg)
    pt_league = k.parts("pitches", ["game_type", "pitch_type", "description"])
    pt_league = pt_league[pt_league.game_type.eq("R")]
    pt_league["grp"] = pt_league.pitch_type.map(GROUPS)
    league_whiff = pt_league.groupby("grp").description.apply(lambda d: d.astype(str).isin(k.WHIFFS).mean())
    br = batter_rates(league_whiff)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["game_date"] = pd.to_datetime(starts.game_date)
    lu = lineups(pa).merge(br, on=["batter", "game_date"], how="left")
    for g in G:
        lu[g] = lu[g].fillna(league_whiff[g])
    lu["wt"] = k.ORDER_W[lu.order.clip(0, 8).to_numpy()]
    st = starts[["game_pk", "pitcher", "fielding_home"]].merge(arsenal, on=["game_pk", "pitcher"], how="left")
    m = lu.merge(st, on=["game_pk", "fielding_home"], how="inner")
    m["mw"] = sum(m[f"use_{g}"] * m[g] for g in G)
    m["mr"] = sum(m[f"use_{g}"] * m[f"px_{g}"] * m[g] / league_whiff[g] for g in G)
    m["gen"] = sum(league_usage[g] * m[g] for g in G)
    agg = m.groupby(["game_pk", "pitcher"]).apply(lambda x: pd.Series({
        "matchup_whiff": np.average(x.mw, weights=x.wt), "matchup_rel": np.average(x.mr, weights=x.wt),
        "lineup_generic": np.average(x.gen, weights=x.wt)}), include_groups=False).reset_index()
    agg["matchup_edge"] = agg.matchup_whiff / agg.lineup_generic
    starts = starts.merge(agg, on=["game_pk", "pitcher"], how="left")

    # Test 2: two-part model refitted with the matchup inputs (same training seasons).
    feats = k.FEATURES3 + k.FEATURES4_ADD + MATCHUP
    train = starts[starts.k_bf_shrunk.notna() & starts.season.between(2022, 2024)]
    five = k._with_features(feats, k.fit_two_part, train)
    rows = pd.read_csv(k.OUT / "market_rows.csv.gz")
    rows["game_date"] = pd.to_datetime(rows.game_date)
    rows = rows[rows.main].merge(starts[["game_pk", "pitcher", "opp_k_weighted"] + [c for c in feats if c not in ("opp_k_weighted",)]],
                                 on=["game_pk", "pitcher"], how="left")
    rows["p_five"] = k._with_features(feats, k.two_part_p_over, rows, rows.point.to_numpy(float), five)[0]
    lg = lambda p: np.log(np.clip(p, 1e-4, 1 - 1e-4) / (1 - np.clip(p, 1e-4, 1 - 1e-4)))  # noqa: E731
    import statsmodels.api as sm
    res = {"coverage": float(rows.matchup_edge.notna().mean()), "windows": {}}
    for name, w in {"2025": rows.game_date.dt.year.eq(2025),
                    "2026 Apr-Jul": rows.game_date.between("2026-03-01", "2026-07-31"),
                    "2025+2026": rows.game_date.dt.year.isin([2025, 2026])}.items():
        g = rows[w].dropna(subset=["matchup_edge", "opp_k_weighted"]).copy()
        z = lambda c: (g[c] - g[c].mean()) / g[c].std()  # noqa: E731
        groups = g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
        # Test 1: market minus model (two-part with stuff) on the matchup edge, with the lineup's K vs hand.
        X = sm.add_constant(np.column_stack([z("matchup_edge"), z("opp_k_weighted")]))
        t1 = sm.OLS(lg(g.market_p_over) - lg(g.p_four), X).fit(cov_type="cluster", cov_kwds={"groups": groups})
        # Test 3: outcome on the market and the matchup edge.
        X3 = sm.add_constant(np.column_stack([lg(g.market_p_over), z("matchup_edge")]))
        t3 = sm.Logit(g.y, X3).fit(disp=0, cov_type="cluster", cov_kwds={"groups": groups})
        y = g.y.to_numpy()
        lm, l4, l5 = k.log_loss(g.market_p_over, y), k.log_loss(g.p_four, y), k.log_loss(g.p_five, y)
        res["windows"][name] = {
            "rows": int(len(g)),
            "test1_market_minus_model_on_matchup_edge": {"coef": float(t1.params[1]), "se": float(t1.bse[1]),
                                                          "opp_k_coef": float(t1.params[2]), "opp_k_se": float(t1.bse[2])},
            "test2_x1000_vs_market": {"stuff_model": 1e3 * float((l4 - lm).mean()),
                                      "with_matchup": 1e3 * float((l5 - lm).mean()),
                                      "with_matchup_ci95": [round(1e3 * c, 2) for c in k.clustered(l5 - lm, groups)],
                                      "matchup_minus_stuff": 1e3 * float((l5 - l4).mean()),
                                      "matchup_minus_stuff_ci95": [round(1e3 * c, 2) for c in k.clustered(l5 - l4, groups)]},
            "test3_outcome_logit": {"market": float(t3.params[1]), "market_se": float(t3.bse[1]),
                                    "matchup_edge": float(t3.params[2]), "matchup_edge_se": float(t3.bse[2])},
            "corr_matchup_edge_vs_k_rate": float(np.corrcoef(g.matchup_edge, g.k / g.bf)[0, 1]) if "bf" in g else None}
    (OUT / "summary.json").write_text(json.dumps(res, indent=1) + "\n")
    print(json.dumps(res, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
