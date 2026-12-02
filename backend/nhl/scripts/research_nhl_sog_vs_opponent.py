#!/usr/bin/env python3
"""SOG candidate: the player's past results against tonight's opponent (NHL Backlog P2.84; read-only).

From every earlier game he played against tonight's opponent (2023-24 onward, regular season and playoffs,
strictly before tonight's date): ``h2h_games``; ``h2h_sog60`` (SOG per 60 against them); ``h2h_ratio``
(his shots against them over what his own overall rate to that date gives in those minutes, shrunk with
5 shots on each side). Arms on V2's recipe: V2, H2H, MR_LINEUP, MR_LINEUP_H2H; windows as P2.82. Writes
``artifacts/analysis/nhl/sog_hgb_count_model/vs_opponent_2026-12-02/predictions.pkl``.

    ./bin/python backend/nhl/scripts/research_nhl_sog_vs_opponent.py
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

OUT = ROOT / "artifacts/analysis/nhl/sog_hgb_count_model/vs_opponent_2026-12-02"
KEYS = ["game_id", "player_id"]
H2H = ["h2h_games", "h2h_sog60", "h2h_ratio"]
K_SHOTS = 5.0
MR_LINEUP = FEATURES + MEMORY + ROLE + LINEUP
ARMS = {"V2": FEATURES, "H2H": FEATURES + H2H, "MR_LINEUP": MR_LINEUP, "MR_LINEUP_H2H": MR_LINEUP + H2H}


def h2h_inputs(logs: pd.DataFrame) -> pd.DataFrame:
    """Per player-game, strictly earlier games against the same opponent (same-day rows excluded)."""
    g = logs[logs.game_type.isin(["02", "03"]) & logs.toi_minutes.gt(0)].copy()
    g["opp_id"] = np.where(g.is_home.astype(bool), g.away_team_id, g.home_team_id).astype(int)
    g = g.sort_values(["player_id", "game_date", "game_id"]).drop_duplicates(KEYS)
    g["sog"] = g.shots_on_goal.fillna(0.0)
    # his overall rate before each game (cumulative, strict prior)
    p = g.groupby("player_id")
    rate = (p.sog.cumsum() - g.sog) / ((p.toi_minutes.cumsum() - g.toi_minutes) / 60)
    g["exp_here"] = rate.replace([np.inf, -np.inf], np.nan) * g.toi_minutes / 60   # what his prior rate gives in this game's minutes
    g["exp_here"] = g.exp_here.fillna(g.sog)   # his first game in the data has no prior rate: counted as neutral
    q = g.groupby(["player_id", "opp_id"])
    n = q.cumcount()
    s = q.sog.cumsum() - g.sog
    t = q.toi_minutes.cumsum() - g.toi_minutes
    e = q.exp_here.cumsum() - g.exp_here
    # exp_here uses the rate before each earlier game, known at that time; all terms are from strictly earlier games
    g["h2h_games"] = n.astype(float)
    g["h2h_sog60"] = (60 * s / t).where(t > 0)
    g["h2h_ratio"] = ((s + K_SHOTS) / (e + K_SHOTS)).where(n > 0)
    return g[KEYS + H2H]


def main() -> int:
    f = lineup_research.frame()
    logs, _ = research.pull()
    f = f.merge(h2h_inputs(logs), on=KEYS, how="left")
    f["h2h_games"] = f.h2h_games.fillna(0.0)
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
        print(window, "train", len(a), "test", len(b), "h2h coverage", round(float(b.h2h_games.gt(0).mean()), 3),
              "median games", float(b.h2h_games.median()), flush=True)
    OUT.mkdir(parents=True, exist_ok=True)
    cols = ["window", "date", "game_id", "player_id", "shots_on_goal", *ARMS, *H2H]
    pd.concat(out)[cols].to_pickle(OUT / "predictions.pkl")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
