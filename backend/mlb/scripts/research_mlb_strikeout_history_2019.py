#!/usr/bin/env python3
"""Does earlier history help? 2019 and 2021 as added training (MLB 2027 off-season, 2026-11-20).

Research only, read-only. Operator 2026-11-20: "Backfill 2018-2020", then "Run the 2019 test".
Agreed use: 2020 is history only (never training rows), 2019 is tested as added training, 2018 is
2019's prior season. The 2018-2026 platform (normalized v3) also gives 2021 its prior season (2020)
for the first time, so 2021 is tested as added training too. Seven-inning doubleheader starts (2020,
2021; Retrosheet `gameinfo.innings` = 7, every game that date at that park) are never training rows.

Inputs are rebuilt on v3 exactly as the strikeout script builds them (FEATURES3 + pitch quality, the
pitch-quality models scored from 2019, each season fitted on the two before). The model is the
walk-forward chosen settings (7 leaves, 200 starts per leaf, learning rate 0.03), each graded season
fitted on earlier seasons only, with three training sets:

  A  2022 to the season before (as the walk-forward retrain)
  B  2021 to the season before
  C  2019 and 2021 to the season before

Graded on the same main market lines (no calibration layer): 2024, 2025, 2026.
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
_spec = importlib.util.spec_from_file_location("wf", ROOT / "backend/mlb/scripts/research_mlb_strikeout_walk_forward.py")
wf = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(wf)
k = wf.k
V3 = ROOT / "backend/mlb/data/external/normalized/v3"
RETRO = ROOT / "backend/mlb/data/external/retrosheet/raw/csv_release_through_2025/extracted/gameinfo.csv"
OUT = k.OUT / "history_2019"
TEAM = {"CHA": "CWS", "KCA": "KC", "TBA": "TB", "SDN": "SD", "SFN": "SF", "LAN": "LAD", "NYA": "NYY", "NYN": "NYM",
        "CHN": "CHC", "SLN": "STL", "WAS": "WSH", "ANA": "LAA", "ARI": "AZ", "OAK": "OAK"}
SETS = {"A 2022+": lambda s, t: s.between(2022, t - 1),
        "B 2021+": lambda s, t: s.between(2021, t - 1),
        "C 2019 + 2021+": lambda s, t: s.eq(2019) | s.between(2021, t - 1)}


def build_starts() -> pd.DataFrame:
    k.NORM = V3
    k.STUFF_FIRST_SEASON = 2019
    pg, pa = k.pitcher_games()
    starts = k.pitcher_inputs(pg)
    starts = starts.merge(k.opponent_inputs(pa, starts), on=["game_pk", "fielding_home"], how="left")
    starts["pitcher"] = starts.pitcher.astype("int64")
    starts = starts.merge(k.transaction_inputs(starts), on=["game_pk", "pitcher"], how="left")
    pg["pitcher"] = pg.pitcher.astype("int64")
    starts = starts.merge(k.stuff_inputs(starts, pg), on=["game_pk", "pitcher"], how="left")
    return starts[starts.season.ge(2019)].copy()


def seven_inning(starts: pd.DataFrame) -> pd.Series:
    gi = pd.read_csv(RETRO, dtype=str, low_memory=False, usecols=["date", "hometeam", "innings", "gametype", "season"])
    gi = gi[gi.gametype.eq("regular") & gi.innings.eq("7")]
    seven = set(zip(pd.to_datetime(gi.date).dt.strftime("%Y-%m-%d"), gi.hometeam.map(lambda x: TEAM.get(x, x))))
    home = starts.home_team.replace({"ARI": "AZ"})
    keys = list(zip(pd.to_datetime(starts.game_date).dt.strftime("%Y-%m-%d"), home))
    return pd.Series([x in seven for x in keys], index=starts.index)


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    starts = build_starts()
    starts["seven_inning"] = seven_inning(starts)
    starts.drop(columns=[c for c in starts.columns if c.endswith("_cum")]).to_csv(OUT / "starts_v3.csv.gz", index=False)
    usable = starts.k_bf_shrunk.notna() & ~starts.seven_inning & starts.season.ne(2020)
    mk = pd.read_csv(k.OUT / "market_rows.csv.gz", parse_dates=["game_date"])
    rows = mk[mk.main].merge(starts[["game_pk", "pitcher"] + wf.FEATS], on=["game_pk", "pitcher"], how="left")
    res = {"starts_by_season": starts.groupby("season").size().to_dict(),
           "seven_inning_starts": starts[starts.seven_inning].groupby("season").size().to_dict(),
           "usable_training_starts": starts[usable].groupby("season").size().to_dict(),
           "lined_rows_missing_features": int(rows[wf.FEATS[0]].isna().sum()), "grades": []}
    print(json.dumps({k_: v for k_, v in res.items() if k_ != "grades"}, default=str), flush=True)
    for season in (2024, 2025, 2026):
        g = rows[rows.season.eq(season)].copy()
        for name, sel in SETS.items():
            tr = starts[usable & sel(starts.season, season)]
            g["p"] = wf.predict(g, wf.fit(tr, wf.SETTINGS[wf.CHOSEN]))
            r = wf.grade(g, "p")
            res["grades"].append({"season": season, "training": name, "training_seasons": sorted(tr.season.unique().tolist()),
                                  "training_starts": int(len(tr)), "rows": int(len(g)), **r})
            print(season, f"{name:<16}", f"{len(tr):6d} starts", f"{r['x1000']:+6.1f}", r["ci95"], flush=True)
            g[f"p_{name[0]}"] = g.p
        rows.loc[g.index, [f"p_{n[0]}" for n in SETS]] = g[[f"p_{n[0]}" for n in SETS]]
    # Paired differences vs A, all three seasons together and per season.
    pairs = []
    for s in (2024, 2025, 2026, "2024-2026"):
        g = rows[rows.season.eq(s)] if s != "2024-2026" else rows[rows.season.between(2024, 2026)]
        y, dates = g.y.to_numpy(), g.game_date.dt.strftime("%Y-%m-%d").to_numpy()
        la = k.log_loss(g.p_A, y)
        for n in ("B", "C"):
            d = k.log_loss(g[f"p_{n}"], y) - la
            pairs.append({"season": s, "set": n, "minus_A_x1000": round(1e3 * float(d.mean()), 2),
                          "ci95": [round(1e3 * c, 2) for c in k.clustered(d, dates)]})
            print(s, n, "minus A", pairs[-1]["minus_A_x1000"], pairs[-1]["ci95"], flush=True)
    res["paired_vs_A"] = pairs
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    rows[["game_pk", "pitcher", "game_date", "season", "point", "y", "market_p_over", "p_A", "p_B", "p_C"]].to_csv(
        OUT / "rows.csv.gz", index=False)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
