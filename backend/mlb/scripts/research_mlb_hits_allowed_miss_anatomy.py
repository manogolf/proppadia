#!/usr/bin/env python3
"""What drove last season's starter hits-allowed misses? (MLB 2027 off-season, 2026-11-20)

Research only, read-only. Operator 2026-11-20: "last season the pipeline captured predicted vs actual
hits allowed by pitcher ... understanding what contributed to over and under misses might be a good
starting point."

Predictions: the hits-environment pipeline's pregame rows
(`artifacts/analysis/mlb/hits_environment_snapshots/<date>/*hits_allowed_rows*.csv`, live from
2026-06-16; the earlier backfill is excluded because it was not pregame): for each pitcher-game the
last snapshot taken before first pitch; `expected_hits_allowed_matchup` and the market line.
Actuals: Statcast plate appearances of that start (normalized v2): batters faced, hits, strikeouts,
walks + hit by pitch, balls in play and expected hits from contact quality (Statcast xBA on balls in
play; home runs count as hits in both).

Each miss (actual minus expected hits) splits into
  workload  (actual batters faced - expected batters faced) x expected hits per batter faced,
            expected batters faced = the strikeout work's two-part workload model
            (`starts.csv.gz` column bf_mu4) and expected hits per batter = expected hits / that;
  contact   (balls in play + home runs per batter, actual vs league-typical for expected) -- folded
            into: actual batters faced x (expected-hit rate from contact - expected rate);
  luck      actual hits - expected hits from contact quality (Statcast xBA).
Reported for over-misses (actual >= expected + 2) and under-misses (actual <= expected - 2), by
pitcher type, and for the market line (how often the line, not the expectation, was on the right side).
"""
from __future__ import annotations

import glob
import importlib.util
import json
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
_spec = importlib.util.spec_from_file_location("kmodel", ROOT / "backend/mlb/scripts/research_mlb_pitcher_strikeouts_count_model.py")
k = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(k)
SNAP = ROOT / "artifacts/analysis/mlb/hits_environment_snapshots"
OUT = ROOT / "artifacts/analysis/model_development/mlb_hits_allowed_miss_anatomy/2026-11-20"


def predictions() -> pd.DataFrame:
    games = k.parts("games", ["game_pk", "official_start_time", "game_date"])
    games = games.dropna(subset=["official_start_time"])
    games["start"] = pd.to_datetime(games.official_start_time, utc=True)
    rows = []
    for f in glob.glob(str(SNAP / "*" / "*hits_allowed_rows*.csv")):
        stamp = re.search(r"__(\d{8}T\d{6})Z", f)
        if not stamp:
            continue
        t = pd.read_csv(f, usecols=lambda c: c in {"game_id", "player_id", "player_name", "line",
                                                   "expected_hits_allowed_matchup", "pitcher_expected_hits_allowed_weighted",
                                                   "offense_factor_vs_league_clamped", "forecast_status", "trusted_forecast"})
        rows.append(t.assign(snap=pd.Timestamp(stamp.group(1), tz="UTC")))
    p = pd.concat(rows, ignore_index=True).dropna(subset=["expected_hits_allowed_matchup"])
    p = p.merge(games[["game_pk", "start"]], left_on="game_id", right_on="game_pk", how="inner")
    p = p[p.snap < p.start].sort_values("snap").drop_duplicates(["game_id", "player_id"], keep="last")
    return p.rename(columns={"player_id": "pitcher", "expected_hits_allowed_matchup": "exp_h"})


def actuals() -> pd.DataFrame:
    pa = k.parts("plate_appearances", ["game_pk", "game_type", "pitcher", "inning_topbot", "at_bat_number", "hit",
                                       "home_run", "strikeout", "walk", "hit_by_pitch", "events",
                                       "estimated_ba_using_speedangle", "launch_speed"])
    pa = pa[pa.game_type.eq("R")].copy()
    pa["fh"] = pa.inning_topbot.eq("Top")
    first = pa.sort_values("at_bat_number").groupby(["game_pk", "fh"]).pitcher.first().rename("starter").reset_index()
    pa = pa.merge(first, on=["game_pk", "fh"])
    pa = pa[pa.pitcher.eq(pa.starter)]
    num = lambda c: pd.to_numeric(pa[c], errors="coerce").fillna(0)  # noqa: E731
    pa["h"], pa["hr"] = num("hit"), num("home_run")
    pa["kk"] = num("strikeout").clip(upper=1) + pa.events.astype(str).eq("strikeout_double_play")
    pa["bb"] = num("walk") + num("hit_by_pitch")
    xba = pd.to_numeric(pa.estimated_ba_using_speedangle, errors="coerce")
    bip = pa.launch_speed.notna() | xba.notna()
    pa["bip"] = bip.astype(float)
    pa["xh"] = np.where(bip, xba.fillna(pa.h), 0.0)
    return pa.groupby(["game_pk", "pitcher"]).agg(bf=("h", "size"), h=("h", "sum"), hr=("hr", "sum"), k=("kk", "sum"),
                                                  bb=("bb", "sum"), bip=("bip", "sum"), xh=("xh", "sum")).reset_index()


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    p = predictions()
    a = actuals()
    starts = pd.read_csv(k.OUT / "starts.csv.gz", usecols=["game_pk", "pitcher", "bf_mu4", "k_bf_shrunk", "bf_l5_m",
                                                            "starts_season", "days_since_il_return"])
    d = p.merge(a, on=["game_pk", "pitcher"], how="inner").merge(starts, on=["game_pk", "pitcher"], how="left")
    d = d.dropna(subset=["bf_mu4"])
    for c in ("line", "exp_h", "h"):
        d[c] = pd.to_numeric(d[c], errors="coerce")
    d["miss"] = d.h - d.exp_h
    d["r_exp"] = d.exp_h / d.bf_mu4
    d["workload"] = (d.bf - d.bf_mu4) * d.r_exp
    d["contact"] = d.xh - d.bf * d.r_exp          # quality and amount of contact allowed beyond expectation
    d["luck"] = d.h - d.xh                         # hits beyond what contact quality predicts
    assert np.allclose(d.workload + d.contact + d.luck, d.miss)
    d["kind"] = np.select([d.miss >= 2, d.miss <= -2], ["over-miss (2+ more hits)", "under-miss (2+ fewer)"], "within 2")
    d["k_minus_exp"] = d.k - d.bf * d.k_bf_shrunk
    d["line_side_right"] = np.where(d.line.notna(), np.sign(d.h - d.line) == np.sign(d.exp_h - d.line), np.nan)

    def prof(g):
        return pd.Series({"starts": len(g), "mean_miss": g.miss.mean(), "workload": g.workload.mean(),
                          "contact": g.contact.mean(), "luck": g.luck.mean(), "bf_actual": g.bf.mean(),
                          "bf_expected": g.bf_mu4.mean(), "k_minus_expected": g.k_minus_exp.mean(),
                          "walks_hbp": g.bb.mean(), "hr": g.hr.mean(), "exp_h": g.exp_h.mean(), "h": g.h.mean(),
                          "line": g.line.mean()})
    t = d.groupby("kind").apply(prof, include_groups=False)
    # variance share of each component in the misses
    var = {c: float(np.cov(d[c], d.miss)[0, 1] / d.miss.var()) for c in ("workload", "contact", "luck")}
    lined = d[d.line.notna() & (d.line != d.exp_h)]
    summary = {"starts": int(len(d)), "dates": int(d.game_date.nunique()) if "game_date" in d else None,
               "window": [str(d.snap.min().date()), str(d.snap.max().date())],
               "mae_expected": float(d.miss.abs().mean()), "bias_actual_minus_expected": float(d.miss.mean()),
               "mae_line": float((d.h - d.line).abs().mean()) if d.line.notna().any() else None,
               "share_of_miss_variance": var,
               "expectation_on_right_side_of_line": float(lined.line_side_right.mean()), "lined_starts": int(len(lined))}
    t.round(3).to_csv(OUT / "miss_profile.csv")
    d.to_csv(OUT / "rows.csv.gz", index=False)
    (OUT / "summary.json").write_text(json.dumps(summary, indent=1) + "\n")
    pd.set_option("display.width", 250)
    print(json.dumps(summary, indent=1))
    print(t.round(2).T.to_string())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
