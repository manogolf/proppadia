#!/usr/bin/env python3
"""Season workload against the pitcher's past high (MLB 2027 off-season, 2026-11-20).

Research only, read-only. Operator 2026-11-20: "Test workload caps". Teams manage young and
returning pitchers' innings as they near past highs, often without an announced limit; the market's
short-outing edge is largest in August-September. Inputs, strictly before the game, in batters faced
(MLB plus minor leagues; innings are about batters faced / 4.3):

  wl_season         batters faced this season before the game: MLB (all appearances) plus
                    same-season minor-league game logs dated before it (call-ups and rehab);
  wl_prev           last season's total (MLB + minor leagues);
  wl_high           the most in any earlier season (MLB from 2021, normalized v2; minor leagues from
                    2018), so veterans' highs before 2021 are missing -- years_tracked says how many
                    earlier seasons are covered;
  wl_vs_prev, wl_vs_high   wl_season over those, and the same projected to the season's end at the
                    pitcher's current pace (wl_pace_vs_high);
  season_day        days since the season's first MLB game.

Model: the pitch-quality two-part model (FEATURES3 + stuff, 2022-24 training) refitted with these
inputs; graded on the same main market lines (no calibration layer), overall, where the market expects
the shortest outings, and for starts past 80% of the past high.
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
milb = _load("milb", "backend/mlb/scripts/research_mlb_strikeout_minor_league_priors.py")
OUT = k.OUT / "workload_caps"
CAPS = ["wl_season", "wl_prev", "wl_high", "years_tracked", "wl_vs_prev", "wl_vs_high", "wl_pace_vs_high", "season_day"]


def cap_inputs(starts: pd.DataFrame) -> pd.DataFrame:
    pg, _ = k.pitcher_games()
    pg["pitcher"] = pg.pitcher.astype("int64")
    pg["game_date"] = pd.to_datetime(pg.game_date)
    tot = milb.season_totals()
    logs = milb.game_logs()
    # Season totals, MLB + minor leagues.
    mlb_s = pg.groupby(["pitcher", "season"]).bf.sum().rename("mlb")
    mi_s = tot.groupby(["pitcher", "season"]).bf.sum().rename("mi")
    seas = pd.concat([mlb_s, mi_s], axis=1).fillna(0)
    seas["total"] = seas.mlb + seas.mi
    seas = seas.reset_index()
    first_mlb = 2021
    rows = []
    for s in range(2022, 2027):
        e = seas[seas.season.lt(s)]
        tracked = e[(e.season >= first_mlb) | (e.mi > 0)]
        hi = tracked.groupby("pitcher").agg(wl_high=("total", "max"), years_tracked=("season", "nunique")).reset_index()
        prev = seas[seas.season.eq(s - 1)][["pitcher", "total"]].rename(columns={"total": "wl_prev"})
        rows.append(hi.merge(prev, on="pitcher", how="outer").assign(season=s))
    past = pd.concat(rows, ignore_index=True)
    # This season before the game date: MLB appearances + minor-league game logs.
    o = starts[["game_pk", "pitcher", "season", "game_date"]].copy()
    o["game_date"] = pd.to_datetime(o.game_date)
    ev = pd.concat([pg[["pitcher", "game_date", "bf"]], logs[["pitcher", "date", "bf"]].rename(columns={"date": "game_date"})])
    ev = ev.groupby(["pitcher", "game_date"], as_index=False).bf.sum().sort_values("game_date")
    ev["season"] = ev.game_date.dt.year
    ev["cum"] = ev.groupby(["pitcher", "season"]).bf.cumsum()
    o = o.sort_values("game_date").reset_index(drop=True)
    o["lookup"] = o.game_date - pd.Timedelta(days=1)
    m = pd.merge_asof(o, ev[["pitcher", "game_date", "season", "cum"]].rename(columns={"game_date": "ev_date", "season": "ev_season"}),
                      left_on="lookup", right_on="ev_date", by="pitcher", direction="backward")
    m["wl_season"] = m.cum.where(m.ev_season.eq(m.season)).fillna(0)
    m = m.merge(past, on=["pitcher", "season"], how="left")
    opening = pg.groupby("season").game_date.min()
    ending = pg.groupby("season").game_date.max()
    m["season_day"] = (m.game_date - m.season.map(opening)).dt.days
    length = (m.season.map(ending) - m.season.map(opening)).dt.days.where(m.season.lt(2026), 185)
    m["wl_vs_prev"] = m.wl_season / m.wl_prev.replace(0, np.nan)
    m["wl_vs_high"] = m.wl_season / m.wl_high.replace(0, np.nan)
    pace = m.wl_season * length / m.season_day.clip(lower=14)
    m["wl_pace_vs_high"] = pace / m.wl_high.replace(0, np.nan)
    return m[["game_pk", "pitcher"] + CAPS]


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    starts = starts.drop(columns=[c for c in CAPS if c in starts]).merge(cap_inputs(starts), on=["game_pk", "pitcher"], how="left")
    base = k.FEATURES3 + k.FEATURES4_ADD
    feats = base + CAPS
    train = starts[starts.k_bf_shrunk.notna() & starts.season.between(2022, 2024)]
    fb = k._with_features(base, k.fit_two_part, train)
    fc = k._with_features(feats, k.fit_two_part, train)
    mk = pd.read_csv(k.OUT / "market_rows.csv.gz")
    rows = mk[mk.main].merge(starts[["game_pk", "pitcher", "bf"] + feats], on=["game_pk", "pitcher"], how="left")
    pt = rows.point.to_numpy(float)
    rows["p_base"], rows["mu_base"], _ = k._with_features(base, k.two_part_p_over, rows, pt, fb)
    rows["p_cap"], rows["mu_cap"], _ = k._with_features(feats, k.two_part_p_over, rows, pt, fc)
    rows["game_date"] = pd.to_datetime(rows.game_date)
    w = pd.read_csv(k.OUT / "workload_split/rows.csv.gz").drop_duplicates(["game_pk", "pitcher"])[["game_pk", "pitcher", "mu_market"]]
    rows = rows.merge(w, on=["game_pk", "pitcher"], how="left")
    rows["wl_fifth"] = pd.qcut(rows.mu_market - rows.mu_base, 5, labels=False)
    out = []
    windows = {"2025 (criteria 1-2)": rows.season.eq(2025),
               "2026 Apr-Jul (criterion 3)": rows.game_date.between("2026-03-01", "2026-07-31"),
               "2026 Aug-Sep": rows.game_date.between("2026-08-01", "2026-09-30"),
               "2025-26 Aug-Sep": rows.game_date.dt.month.isin([8, 9]) & rows.season.ge(2025)}
    groups = {"all": True, "market expects shortest (fifth 1)": rows.wl_fifth.eq(0),
              "past 80% of past high": rows.wl_vs_high.gt(0.8)}
    for name, wmask in windows.items():
        for grp, gm in groups.items():
            g = rows[wmask & gm]
            if g.empty:
                continue
            y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
            lm, lb, lc = k.log_loss(g.market_p_over, y), k.log_loss(g.p_base, y), k.log_loss(g.p_cap, y)
            out.append({"window": name, "starts": grp, "rows": int(len(g)),
                        "base_minus_market_x1000": round(1e3 * float((lb - lm).mean()), 2),
                        "caps_minus_market_x1000": round(1e3 * float((lc - lm).mean()), 2),
                        "caps_ci95": [round(1e3 * c, 2) for c in k.clustered(lc - lm, dates)],
                        "caps_minus_base_x1000": round(1e3 * float((lc - lb).mean()), 2),
                        "caps_minus_base_ci95": [round(1e3 * c, 2) for c in k.clustered(lc - lb, dates)],
                        "bf_actual": round(float(g.bf.mean()), 2), "bf_base": round(float(g.mu_base.mean()), 2),
                        "bf_caps": round(float(g.mu_cap.mean()), 2),
                        "bf_market": round(float(g.mu_market.mean()), 2) if g.mu_market.notna().any() else None,
                        "bf_mae_base": round(float((g.bf - g.mu_base).abs().mean()), 3),
                        "bf_mae_caps": round(float((g.bf - g.mu_cap).abs().mean()), 3)})
    # Descriptive: do starts deep into a season's workload, relative to the past high, run shorter?
    s = starts[starts.season.ge(2023) & starts.wl_vs_high.notna()].copy()
    s["band"] = pd.cut(s.wl_vs_high, [-0.01, 0.5, 0.8, 1.0, 1.2, 99], labels=["<50%", "50-80%", "80-100%", "100-120%", ">120%"])
    desc = s.groupby("band", observed=True).agg(starts=("bf", "size"), bf=("bf", "mean"), pitches=("pitches", "mean"),
                                               bf_l5=("bf_l5_m", "mean")).reset_index()
    late = s[s.season_day.gt(120)]
    desc_late = late.groupby("band", observed=True).agg(starts=("bf", "size"), bf=("bf", "mean"),
                                                       pitches=("pitches", "mean"), bf_l5=("bf_l5_m", "mean")).reset_index()
    cov = starts[starts.season.ge(2025)]
    res = {"coverage_2025_2026": {c: round(float(cov[c].notna().mean()), 3) for c in CAPS},
           "by_share_of_past_high_2023_2026": desc.round(2).to_dict("records"),
           "by_share_of_past_high_after_day_120": desc_late.round(2).to_dict("records"), "grades_main_lines": out}
    rows[["game_pk", "pitcher", "game_date", "point", "y", "market_p_over", "p_base", "p_cap", "mu_base", "mu_cap",
          "mu_market", "bf", "wl_vs_high"]].to_csv(OUT / "rows.csv.gz", index=False)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    print(json.dumps(res["coverage_2025_2026"]))
    print(desc.round(2).to_string(index=False))
    print("after day 120"); print(desc_late.round(2).to_string(index=False))
    for r in out:
        print(r["window"][:15], f'{r["starts"][:22]:<22}', r["rows"], r["base_minus_market_x1000"], r["caps_minus_market_x1000"],
              r["caps_ci95"], "chg", r["caps_minus_base_x1000"], r["caps_minus_base_ci95"],
              "bf", r["bf_actual"], r["bf_base"], r["bf_caps"], r["bf_market"], "mae", r["bf_mae_base"], r["bf_mae_caps"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
