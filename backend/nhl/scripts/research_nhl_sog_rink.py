#!/usr/bin/env python3
"""SOG candidate: rink (home scorer) factor for tonight's arena (NHL Backlog P2.88; read-only).

Rink factor at the home team's arena, strictly before tonight (2023-24 onward, regular season): total SOG
(both teams) in its home games over total SOG in its away games, each decayed by games (half-life 40) and
shrunk to the 2023-24 league mean with 10 games on each side. Arms on V2's recipe: V2, RINK, MR_LINEUP,
MR_LINEUP_RINK; windows as P2.82. Writes
``artifacts/analysis/nhl/sog_hgb_count_model/rink_2026-12-02/predictions.pkl`` and prints the descriptive
spread and season-to-season persistence first.

    ./bin/python backend/nhl/scripts/research_nhl_sog_rink.py
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_lineup_inputs as lineup_research  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_pbp_inputs as pbp  # noqa: E402
from backend.nhl.sog_hgb_features import BASE_KW, FEATURES  # noqa: E402
from backend.nhl.sog_lineup_inputs import LINEUP  # noqa: E402
from backend.nhl.sog_memory_role import MEMORY, ROLE  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/sog_hgb_count_model/rink_2026-12-02"
KEYS = ["game_id", "player_id"]
HALF_LIFE, K_GAMES = 40.0, 10.0
MR_LINEUP = FEATURES + MEMORY + ROLE + LINEUP
ARMS = {"V2": FEATURES, "RINK": FEATURES + ["rink_factor"], "MR_LINEUP": MR_LINEUP,
        "MR_LINEUP_RINK": MR_LINEUP + ["rink_factor"]}


def game_totals(logs: pd.DataFrame) -> pd.DataFrame:
    g = logs[logs.game_type.eq("02")].groupby(["game_id", "game_date", "season", "home_team_id", "away_team_id"],
                                                as_index=False).shots_on_goal.sum()
    return g.rename(columns={"shots_on_goal": "total"}).sort_values(["game_date", "game_id"])


def _prior_decayed(seq: pd.DataFrame) -> pd.DataFrame:
    """Per row: decayed sum of earlier totals and of weights (strictly prior), in this team's own sequence."""
    a = 0.5 ** (1 / HALF_LIFE)
    s = w = 0.0
    ps, pw = [], []
    for x in seq.total.to_numpy(float):
        ps.append(s); pw.append(w)
        s, w = s * a + x, w * a + 1
    return seq.assign(dsum=ps, dw=pw)


def rink_factors(totals: pd.DataFrame) -> pd.DataFrame:
    """Rink factor for each game's arena from that home team's earlier home and away games."""
    mean = float(totals[totals.season.eq(2023)].total.mean())
    home = totals.rename(columns={"home_team_id": "team"})[["game_id", "game_date", "team", "total"]]
    away = totals.rename(columns={"away_team_id": "team"})[["game_id", "game_date", "team", "total"]]
    h = pd.concat([_prior_decayed(x) for _, x in home.groupby("team")])
    a = pd.concat([_prior_decayed(x) for _, x in away.groupby("team")])
    # the arena's away record as of each home game: last away game strictly before that date
    a_next = a.assign(dsum=a.dsum * 0.5 ** (1 / HALF_LIFE) + a.total, dw=a.dw * 0.5 ** (1 / HALF_LIFE) + 1)  # state after that game
    out = []
    for team, hg in h.groupby("team"):
        ag = a_next[a_next.team.eq(team)].sort_values("game_date")[["game_date", "dsum", "dw"]].rename(columns={"dsum": "asum", "dw": "aw"})
        m = pd.merge_asof(hg.sort_values("game_date"), ag, on="game_date", allow_exact_matches=False).fillna({"asum": 0.0, "aw": 0.0})
        out.append(m)
    m = pd.concat(out)
    m["rink_factor"] = ((m.dsum + K_GAMES * mean) / (m.dw + K_GAMES)) / ((m.asum + K_GAMES * mean) / (m.aw + K_GAMES))
    return m[["game_id", "rink_factor"]]


def describe(totals: pd.DataFrame, rf: pd.DataFrame) -> None:
    t = totals.merge(rf, on="game_id")
    print("rink factor 2025-26 games: sd", round(float(t[t.season.eq(2025)].rink_factor.std()), 3),
          "p10/p90", np.round(t[t.season.eq(2025)].rink_factor.quantile([.1, .9]).to_numpy(), 3))
    rows = []
    for season in (2023, 2024, 2025):
        s = totals[totals.season.eq(season)]
        hm = s.groupby("home_team_id").total.mean(); aw = s.groupby("away_team_id").total.mean()
        rows.append((hm / aw).rename(season))
    r = pd.concat(rows, axis=1)
    print("home/away total SOG ratio by arena, season-to-season correlation:",
          {f"{a}->{b}": round(float(r[a].corr(r[b])), 2) for a, b in ((2023, 2024), (2024, 2025))})
    print(r.round(3).sort_values(2025).to_string())


def main() -> int:
    logs, _ = research.pull()
    totals = game_totals(logs)
    rf = rink_factors(totals)
    describe(totals, rf)
    f = lineup_research.frame().merge(rf, on="game_id", how="left")
    out = []
    for window, train, test in (
            ("2025-10..12", f.season.eq(2024), f.season.eq(2025) & f.date.lt("2026-01-01")),
            ("2026-01..04", f.season.isin([2024, 2025]) & f.date.lt("2026-01-01"), f.season.eq(2025) & f.date.ge("2026-01-01")),
            ("2026-10..", f.season.isin([2024, 2025]), f.season.eq(2026) & f.date.le(pbp.LAST_2026_PBP))):
        a, b = f[train], f[test].copy()
        for arm, cols in ARMS.items():
            m = HistGradientBoostingRegressor(**BASE_KW).fit(a[cols].astype(float).to_numpy(), a.shots_on_goal.to_numpy(int))
            b[arm] = m.predict(b[cols].astype(float).to_numpy())
        out.append(b.assign(window=window))
        print(window, "train", len(a), "test", len(b), "rink coverage", round(float(b.rink_factor.notna().mean()), 3), flush=True)
    OUT.mkdir(parents=True, exist_ok=True)
    cols = ["window", "date", "game_id", "player_id", "shots_on_goal", "home_team_id", *ARMS, "rink_factor"]
    pd.concat(out)[cols].to_pickle(OUT / "predictions.pkl")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
