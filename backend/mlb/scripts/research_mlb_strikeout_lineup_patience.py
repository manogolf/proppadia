#!/usr/bin/env python3
"""Opposing lineup patience for the strikeout model (MLB 2027 off-season, 2026-11-20).

Research only, read-only. Operator 2026-11-20: "Test lineup patience". The leash test found the
market's workload edge is at the short end: it expects short outings the model misses, most of them
with no injury, call-up or role flag. Patient lineups run pitch counts up and end starts early, and
the model's opponent inputs are strikeout rates only. Inputs, strictly before the game, built the
same way as the opponent strikeout rate (`opponent_inputs` in the strikeout script: the opposing
starting nine, each batter's season to date plus half the previous season against the pitcher's
hand, shrunk to the league over 120 plate appearances, batting-order weighted):

  opp_ppa         pitches seen per plate appearance;
  opp_bb          walks plus hit by pitch per plate appearance;
  opp_ppa_mean, opp_bb_mean   the unweighted lineup means.

Model: the pitch-quality two-part model (FEATURES3 + stuff, 2022-24 training) refitted with these
inputs; graded on the same main market lines (no calibration layer), overall and by the market-minus-
model workload fifth from the workload split, with batters-faced error.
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
OUT = k.OUT / "lineup_patience"
PATIENCE = ["opp_ppa", "opp_bb", "opp_ppa_mean", "opp_bb_mean"]


def batter_rates(pa: pd.DataFrame, col: str, league: float) -> pd.DataFrame:
    """Strict-prior per-PA mean of `col` per batter vs each pitcher hand (same recipe as batter_k_rates)."""
    b = pa.groupby(["batter", "p_throws", "season", "game_date"]).agg(x=(col, "sum"), n=(col, "size")).reset_index()
    b = b.sort_values(["batter", "p_throws", "game_date"])
    g = b.groupby(["batter", "p_throws", "season"])
    b["x_cur"], b["n_cur"] = g.x.cumsum() - b.x, g.n.cumsum() - b.n
    tot = b.groupby(["batter", "p_throws", "season"]).agg(x_s=("x", "sum"), n_s=("n", "sum")).reset_index()
    tot["season"] += 1
    b = b.merge(tot, on=["batter", "p_throws", "season"], how="left").fillna({"x_s": 0, "n_s": 0})
    b[col] = (b.x_cur + 0.5 * b.x_s + league * k.SHRINK_PA) / (b.n_cur + 0.5 * b.n_s + k.SHRINK_PA)
    return b[["batter", "p_throws", "game_date", col]]


def patience_inputs(starts: pd.DataFrame) -> pd.DataFrame:
    pa = k.parts("plate_appearances", ["game_pk", "game_date", "game_type", "batter", "p_throws", "inning_topbot",
                                       "at_bat_number", "pitches_seen", "walk", "hit_by_pitch"])
    pa = pa[pa.game_type.eq("R")].copy()
    pa["game_date"] = pd.to_datetime(pa.game_date)
    pa["season"] = pa.game_date.dt.year
    pa["fielding_home"] = pa.inning_topbot.eq("Top")
    pa["ppa"] = pd.to_numeric(pa.pitches_seen, errors="coerce")
    pa = pa[pa.ppa.between(1, 20)]
    pa["bbx"] = pd.to_numeric(pa.walk, errors="coerce").fillna(0) + pd.to_numeric(pa.hit_by_pitch, errors="coerce").fillna(0)
    lg_ppa, lg_bb = float(pa.ppa.mean()), float(pa.bbx.mean())
    lineup = (pa.sort_values("at_bat_number").drop_duplicates(["game_pk", "fielding_home", "batter"])
              .groupby(["game_pk", "fielding_home"]).head(9))
    lineup = lineup.assign(order=lineup.groupby(["game_pk", "fielding_home"]).cumcount())
    st = starts[["game_pk", "fielding_home", "throws", "game_date"]].rename(columns={"throws": "hand"}).copy()
    st["game_date"] = pd.to_datetime(st.game_date)
    lineup = lineup[["game_pk", "fielding_home", "batter", "order", "game_date"]].merge(st, on=["game_pk", "fielding_home", "game_date"])
    for col, lg in (("ppa", lg_ppa), ("bbx", lg_bb)):
        r = batter_rates(pa, col, lg).rename(columns={"p_throws": "hand"})
        lineup = lineup.merge(r, on=["batter", "hand", "game_date"], how="left")
        lineup[col] = lineup[col].fillna(lg)
    lineup["w"] = k.ORDER_W[lineup.order.clip(0, 8).to_numpy()]
    lineup["wp"], lineup["wb"] = lineup.w * lineup.ppa, lineup.w * lineup.bbx
    g = lineup.groupby(["game_pk", "fielding_home"])
    out = pd.DataFrame({"opp_ppa": g.wp.sum() / g.w.sum(), "opp_bb": g.wb.sum() / g.w.sum(),
                        "opp_ppa_mean": g.ppa.mean(), "opp_bb_mean": g.bbx.mean()}).reset_index()
    return out


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    starts = starts.drop(columns=[c for c in PATIENCE if c in starts]).merge(
        patience_inputs(starts), on=["game_pk", "fielding_home"], how="left")
    base = k.FEATURES3 + k.FEATURES4_ADD
    feats = base + PATIENCE
    train = starts[starts.k_bf_shrunk.notna() & starts.season.between(2022, 2024)]
    fb = k._with_features(base, k.fit_two_part, train)
    fp = k._with_features(feats, k.fit_two_part, train)
    mk = pd.read_csv(k.OUT / "market_rows.csv.gz")
    rows = mk[mk.main].merge(starts[["game_pk", "pitcher", "bf"] + feats], on=["game_pk", "pitcher"], how="left")
    pt = rows.point.to_numpy(float)
    rows["p_base"], rows["mu_base"], _ = k._with_features(base, k.two_part_p_over, rows, pt, fb)
    rows["p_pat"], rows["mu_pat"], _ = k._with_features(feats, k.two_part_p_over, rows, pt, fp)
    rows["game_date"] = pd.to_datetime(rows.game_date)
    w = pd.read_csv(k.OUT / "workload_split/rows.csv.gz").drop_duplicates(["game_pk", "pitcher"])[["game_pk", "pitcher", "mu_market"]]
    rows = rows.merge(w, on=["game_pk", "pitcher"], how="left")
    rows["wl_fifth"] = pd.qcut(rows.mu_market - rows.mu_base, 5, labels=False)
    out = []
    windows = {"2025 (criteria 1-2)": rows.season.eq(2025),
               "2026 Apr-Jul (criterion 3)": rows.game_date.between("2026-03-01", "2026-07-31"),
               "2026 Aug-Sep": rows.game_date.between("2026-08-01", "2026-09-30")}
    for name, wmask in windows.items():
        for grp, gm in (("all", wmask), ("market expects shortest (fifth 1)", wmask & rows.wl_fifth.eq(0))):
            g = rows[gm]
            if g.empty:
                continue
            y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
            lm, lb, lp = k.log_loss(g.market_p_over, y), k.log_loss(g.p_base, y), k.log_loss(g.p_pat, y)
            out.append({"window": name, "starts": grp, "rows": int(len(g)),
                        "base_minus_market_x1000": round(1e3 * float((lb - lm).mean()), 2),
                        "patience_minus_market_x1000": round(1e3 * float((lp - lm).mean()), 2),
                        "patience_ci95": [round(1e3 * c, 2) for c in k.clustered(lp - lm, dates)],
                        "patience_minus_base_x1000": round(1e3 * float((lp - lb).mean()), 2),
                        "patience_minus_base_ci95": [round(1e3 * c, 2) for c in k.clustered(lp - lb, dates)],
                        "bf_actual": round(float(g.bf.mean()), 2), "bf_base": round(float(g.mu_base.mean()), 2),
                        "bf_patience": round(float(g.mu_pat.mean()), 2),
                        "bf_market": round(float(g.mu_market.mean()), 2) if g.mu_market.notna().any() else None,
                        "bf_mae_base": round(float((g.bf - g.mu_base).abs().mean()), 3),
                        "bf_mae_patience": round(float((g.bf - g.mu_pat).abs().mean()), 3)})
    # Does patience move workload at all? Actual batters faced and pitches by lineup patience fifth.
    s = starts[starts.season.ge(2023) & starts.opp_ppa.notna()].copy()
    s["ppa_fifth"] = pd.qcut(s.opp_ppa, 5, labels=False)
    eff = s.groupby("ppa_fifth").agg(opp_ppa=("opp_ppa", "mean"), bf=("bf", "mean"), pitches=("pitches", "mean"),
                                     k_per_bf=("k", lambda x: 0)).reset_index()
    eff["k_per_bf"] = s.groupby("ppa_fifth").apply(lambda g: g.k.sum() / g.bf.sum(), include_groups=False).to_numpy()
    res = {"workload_by_lineup_patience_2023_2026": eff.round(3).to_dict("records"),
           "corr_opp_ppa_opp_k": round(float(s[["opp_ppa", "opp_k_weighted"]].corr().iloc[0, 1]), 3),
           "grades_main_lines": out}
    rows[["game_pk", "pitcher", "game_date", "point", "y", "market_p_over", "p_base", "p_pat", "mu_base", "mu_pat",
          "mu_market", "bf"]].to_csv(OUT / "rows.csv.gz", index=False)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    print(eff.round(3).to_string(index=False))
    print("corr(opp_ppa, opp_k_weighted)", res["corr_opp_ppa_opp_k"])
    for r in out:
        print(r["window"][:12], f'{r["starts"][:22]:<22}', r["rows"], r["base_minus_market_x1000"], r["patience_minus_market_x1000"],
              r["patience_ci95"], "chg", r["patience_minus_base_x1000"], r["patience_minus_base_ci95"],
              "bf", r["bf_actual"], r["bf_base"], r["bf_patience"], r["bf_market"], "mae", r["bf_mae_base"], r["bf_mae_patience"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
