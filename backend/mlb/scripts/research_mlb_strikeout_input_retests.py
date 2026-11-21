#!/usr/bin/env python3
"""Re-run the five shelved input tests under the walk-forward protocol (MLB 2027 off-season, 2026-11-20).

Research only, read-only. Operator 2026-11-20: "Re-run input tests". The minor-league, leash, lineup
patience, workload-cap and lineup-hitting tests were graded with the old settings, which memorized
their training seasons; their verdicts were shelved. Here each input set is added to the walk-forward
model (chosen settings: 7 leaves, 200 starts per leaf, learning rate 0.03; each graded season fitted on
2022 to the season before only), alone and all together, on the same inputs file as the retrain
(normalized v2). Inputs come from each test's own builder, unchanged. Graded on the same main market
lines (no calibration layer): 2024 (the settings' selection season), 2025 and 2026 held out, each set
paired against the base model.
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
    spec = importlib.util.spec_from_file_location(name, ROOT / "backend/mlb/scripts" / rel)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


wf = _load("wf", "research_mlb_strikeout_walk_forward.py")
milb = _load("milb", "research_mlb_strikeout_minor_league_priors.py")
leash = _load("leash", "research_mlb_strikeout_leash_test.py")
pat = _load("pat", "research_mlb_strikeout_lineup_patience.py")
caps = _load("caps", "research_mlb_strikeout_workload_caps.py")
hit = _load("hit", "research_mlb_strikeout_lineup_hitting.py")
k = wf.k
OUT = k.OUT / "input_retests"
SEASONS = (2024, 2025, 2026)


def build(starts: pd.DataFrame) -> pd.DataFrame:
    pg, _ = k.pitcher_games()
    pg["pitcher"] = pg.pitcher.astype("int64")
    pg["season"] = pd.to_datetime(pg.game_date).dt.year
    mi, _ = milb.milb_inputs(starts, pg)
    starts = starts.merge(mi, on=["game_pk", "pitcher"], how="left")
    anchor = starts.milb_k_bf_season.where(starts.milb_bf_season.ge(30)).fillna(
        starts.milb_k_bf_prior.where(starts.milb_bf_prior.ge(30))).fillna(k.LEAGUE_K)
    mlb_bf = starts.bf_season.fillna(0) * starts.starts_season.fillna(0)
    starts["k_bf_shrunk_milb"] = starts.k_bf_shrunk + (anchor - k.LEAGUE_K) * k.SHRINK_PA / (mlb_bf + k.SHRINK_PA)
    del pg
    starts = starts.merge(leash.leash_inputs(leash.appearances()).drop(columns="last_inn"), on=["game_pk", "pitcher"], how="left")
    starts = starts.merge(pat.patience_inputs(starts), on=["game_pk", "fielding_home"], how="left")
    starts = starts.merge(caps.cap_inputs(starts), on=["game_pk", "pitcher"], how="left")
    opp, park = hit.hitting_inputs(starts)
    games = k.parts("games", ["game_pk", "away_team"]).drop_duplicates("game_pk")
    starts = starts.merge(opp, on=["game_pk", "fielding_home"], how="left").merge(games, on="game_pk", how="left")
    starts["team"] = np.where(starts.fielding_home, starts.home_team, starts.away_team)
    starts = starts.merge(park, on=["home_team", "season"], how="left")
    starts = starts.merge(park.rename(columns={"home_team": "team", "park_woba_factor": "home_park_factor"}),
                          on=["team", "season"], how="left")
    return starts


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    starts = pd.read_csv(k.OUT / "starts.csv.gz")
    starts["pitcher"] = starts.pitcher.astype("int64")
    starts = build(starts)
    sets = {"base": [], "minor-league priors": milb.MILB_FEATURES, "leash": leash.LEASH, "lineup patience": pat.PATIENCE,
            "workload caps": caps.CAPS, "lineup hitting + park": hit.HIT}
    sets["all five"] = sorted({c for v in list(sets.values())[1:] for c in v})
    ok = starts.k_bf_shrunk.notna()
    mk = pd.read_csv(k.OUT / "market_rows.csv.gz", parse_dates=["game_date"])
    allf = sorted(set(wf.FEATS) | set(sets["all five"]))
    rows = mk[mk.main].merge(starts[["game_pk", "pitcher"] + allf], on=["game_pk", "pitcher"], how="left")
    res = {"coverage_2024_2026": {c: round(float(starts[starts.season.ge(2024)][c].notna().mean()), 3) for c in sets["all five"]},
           "grades": [], "paired_vs_base": []}
    for name, extra in sets.items():
        feats = wf.FEATS + [c for c in extra if c not in wf.FEATS]
        col = "p_" + name
        rows[col] = np.nan
        for season in SEASONS:
            m = rows.season.eq(season)
            tr = starts[ok & starts.season.between(2022, season - 1)]
            wf.k.KW = dict(loss="poisson", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
            wf.k.RATE_KW = dict(loss="squared_error", **wf.SETTINGS[wf.CHOSEN], **wf.COMMON)
            parts_ = k._with_features(feats, k.fit_two_part, tr)
            rows.loc[m, col] = k._with_features(feats, k.two_part_p_over, rows[m], rows[m].point.to_numpy(float), parts_)[0]
        for s in SEASONS + ("2024-2026",):
            g = rows[rows.season.eq(s)] if s != "2024-2026" else rows[rows.season.isin(SEASONS)]
            y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
            lm, lx = k.log_loss(g.market_p_over, y), k.log_loss(g[col], y)
            d = lx - lm
            res["grades"].append({"set": name, "season": s, "rows": int(len(g)), "vs_market_x1000": round(1e3 * float(d.mean()), 2),
                                  "ci95": [round(1e3 * c, 2) for c in k.clustered(d, dates)]})
            if name != "base":
                p = lx - k.log_loss(g.p_base, y)
                res["paired_vs_base"].append({"set": name, "season": s, "minus_base_x1000": round(1e3 * float(p.mean()), 2),
                                              "ci95": [round(1e3 * c, 2) for c in k.clustered(p, dates)]})
        line = " | ".join(f"{r['season']} {r['vs_market_x1000']:+6.1f}" for r in res["grades"] if r["set"] == name)
        pair = " | ".join(f"{r['season']} {r['minus_base_x1000']:+5.2f} {r['ci95']}" for r in res["paired_vs_base"] if r["set"] == name)
        print(f"{name:<22} vs market: {line}", flush=True)
        if pair:
            print(f"{'':<22} minus base: {pair}", flush=True)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    rows[["game_pk", "pitcher", "game_date", "season", "point", "y", "market_p_over"] + [f"p_{n}" for n in sets]].to_csv(
        OUT / "rows.csv.gz", index=False)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
