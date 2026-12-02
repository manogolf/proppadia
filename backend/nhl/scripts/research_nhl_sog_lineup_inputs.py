#!/usr/bin/env python3
"""SOG candidate: lineup inputs from shift charts, linemates, role and matchup (NHL Backlog P2.82; read-only).

From each player's previous game (known before tonight): his two most-shared teammates by on-ice time,
their SOG per 60 as of tonight (``sog60_10``), how many of them dress tonight, linemate stability
(overlap with the game before), and his ice-time rank among his team's forwards or defence. Driver or
passenger: his share of his on-ice team attempts (decayed, half-life 10). Matchup: tonight's opponent
defence ranked by recent minutes, on-ice attempts against per 60 of the top pair and of the rest.

Arms on V2's recipe and settings: V2, LINEUP, MR_LINEUP (+ P2.74 memory and role). Windows as P2.74;
2026-27 to the last play-by-play day. No price is an input. Writes
``artifacts/analysis/nhl/sog_hgb_count_model/lineup_inputs_2026-12-01/predictions.pkl``.

    ./bin/python backend/nhl/scripts/research_nhl_sog_lineup_inputs.py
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
from backend.nhl.scripts import research_nhl_sog_pbp_inputs as pbp  # noqa: E402
from backend.nhl.sog_hgb_features import BASE_KW, FEATURES, build, normalize_logs  # noqa: E402
from backend.nhl.sog_memory_role import MEMORY, ROLE, add_inputs as add_memory_role  # noqa: E402
from backend.nhl.sog_lineup_inputs import LINEUP, add_lineup, linemates  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/sog_hgb_count_model/lineup_inputs_2026-12-01"
KEYS = ["game_id", "player_id"]
ARMS = {"V2": FEATURES, "LINEUP": FEATURES + LINEUP, "MR_LINEUP": FEATURES + MEMORY + ROLE + LINEUP}


def frame() -> pd.DataFrame:
    """Research frame: V2 inputs, memory and role, play-by-play per-60 inputs and LINEUP (also used by P2.83)."""
    att, fo, shifts = pbp.load()
    pg = pbp.per_game(att, fo, shifts)
    lm = linemates(shifts)
    print("linemate rows", len(lm), "games", lm.game_id.nunique(), flush=True)
    logs, pos = research.pull()
    f = add_memory_role(build(normalize_logs(logs), pos))
    f = f[f.toi_avg_10.notna() & f.shrunk_lambda_180.notna()].reset_index(drop=True)
    f = add_lineup(pbp.add_inputs(f, pg), lm)
    f["date"] = f.game_date.dt.strftime("%Y-%m-%d")
    return f


def main() -> int:
    f = frame()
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
        print(window, "train", len(a), "test", len(b), "coverage", {c: round(float(b[c].notna().mean()), 3) for c in LINEUP}, flush=True)
    OUT.mkdir(parents=True, exist_ok=True)
    cols = ["window", "date", "game_id", "player_id", "shots_on_goal", "is_defense", *ARMS, *LINEUP]
    pd.concat(out)[cols].loc[:, lambda d: ~d.columns.duplicated()].to_pickle(OUT / "predictions.pkl")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
