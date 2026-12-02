#!/usr/bin/env python3
"""SOG weekly refit: V2's recipe refit every week on all games before it (NHL Backlog P2.83; read-only).

Operator 2026-12-02: "why not update/retrain the model every week?" Each test week (Monday to Sunday) is
predicted by a model fit on every 2024-25 onward game before that Monday, so current-season games enter
training as the season goes. Arms: WEEKLY_V2 (V2's 20 inputs) and WEEKLY_MR_LINEUP (+ P2.74 memory and
role + P2.82 lineup). The static comparators are the P2.82 predictions (one fit per window). Test weeks:
2025-26 regular season and 2026-27 to the last play-by-play day. No price is an input. Writes
``artifacts/analysis/nhl/sog_hgb_count_model/weekly_refit_2026-12-02/predictions.pkl``.

    ./bin/python backend/nhl/scripts/research_nhl_sog_weekly_refit.py
"""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl.scripts import research_nhl_sog_lineup_inputs as lineup_research  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_pbp_inputs as pbp  # noqa: E402
from backend.nhl.sog_hgb_features import BASE_KW, FEATURES  # noqa: E402
from backend.nhl.sog_lineup_inputs import LINEUP  # noqa: E402
from backend.nhl.sog_memory_role import MEMORY, ROLE  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/sog_hgb_count_model/weekly_refit_2026-12-02"
ARMS = {"WEEKLY_V2": FEATURES, "WEEKLY_MR_LINEUP": FEATURES + MEMORY + ROLE + LINEUP}


def weeks(dates: pd.Series) -> list[pd.Timestamp]:
    """Mondays starting each test week that holds games."""
    return sorted({d - pd.Timedelta(days=d.weekday()) for d in pd.to_datetime(dates.unique())})


def main() -> int:
    f = lineup_research.frame()
    test = (f.season.eq(2025)) | (f.season.eq(2026) & f.date.le(pbp.LAST_2026_PBP))
    out = []
    for mon in weeks(f.loc[test, "game_date"].dt.normalize()):
        a = f[f.season.ge(2024) & f.game_date.lt(mon)]
        b = f[test & f.game_date.ge(mon) & f.game_date.lt(mon + pd.Timedelta(days=7))].copy()
        if b.empty:
            continue
        for arm, cols in ARMS.items():
            m = HistGradientBoostingRegressor(**BASE_KW).fit(a[cols].astype(float).to_numpy(), a.shots_on_goal.to_numpy(int))
            b[arm] = m.predict(b[cols].astype(float).to_numpy())
        out.append(b.assign(week=mon.strftime("%Y-%m-%d"), train_rows=len(a)))
        print(mon.date(), "train", len(a), "test", len(b), flush=True)
    OUT.mkdir(parents=True, exist_ok=True)
    cols = ["week", "train_rows", "date", "game_id", "player_id", "shots_on_goal", *ARMS]
    pd.concat(out)[cols].to_pickle(OUT / "predictions.pkl")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
