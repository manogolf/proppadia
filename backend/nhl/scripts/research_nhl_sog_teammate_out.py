#!/usr/bin/env python3
"""SOG candidate: top teammate out (NHL Backlog P2.89; read-only).

Per team-game: players in the team's previous game who do not play tonight, rated by SOG per game over
their last 10 games before tonight (the Points definition of 2026-11-22, rated by shots). Inputs:
``out_top3`` (missing top-3 shooters of the previous lineup), ``out_sog`` (missing players' summed SOG per
game), ``out_share`` (that over the previous lineup's total). Uses who actually sat. Arms on V2's recipe:
V2, OUT, MR_LINEUP, MR_LINEUP_OUT; windows as P2.82. Writes
``artifacts/analysis/nhl/sog_hgb_count_model/teammate_out_2026-12-02/predictions.pkl``.

    ./bin/python backend/nhl/scripts/research_nhl_sog_teammate_out.py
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
from backend.nhl.sog_teammate_out import OUT_INPUTS, teammate_out  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/sog_hgb_count_model/teammate_out_2026-12-02"
KEYS = ["game_id", "player_id"]
MR_LINEUP = FEATURES + MEMORY + ROLE + LINEUP
ARMS = {"V2": FEATURES, "OUT": FEATURES + OUT_INPUTS, "MR_LINEUP": MR_LINEUP, "MR_LINEUP_OUT": MR_LINEUP + OUT_INPUTS}


def main() -> int:
    logs, _ = research.pull()
    f = lineup_research.frame().merge(teammate_out(logs), on=KEYS, how="left")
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
        print(window, "train", len(a), "test", len(b), "top-3 out share of rows", round(float(b.out_top3.gt(0).mean()), 3), flush=True)
    OUT.mkdir(parents=True, exist_ok=True)
    cols = ["window", "date", "game_id", "player_id", "shots_on_goal", *ARMS, *OUT_INPUTS, "own_rank"]
    pd.concat(out)[cols].to_pickle(OUT / "predictions.pkl")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
