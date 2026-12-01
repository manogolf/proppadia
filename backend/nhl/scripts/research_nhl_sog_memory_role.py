#!/usr/bin/env python3
"""SOG candidate: longer memory and recent role inputs, results only (NHL Backlog P2.74; read-only).

V2's recipe (``sog_hgb_features``: same 20 inputs, same settings) plus, from each player's earlier
regular-season games only:

  MEMORY  SOG per 60 and minutes, exponentially decayed with half-lives of 10, 30 and 80 games
  ROLE    last-game and last-3 minutes and PP minutes, 30-game decayed minutes and PP minutes,
          log(last-game / 30-game minutes), last-game minus 30-game PP minutes

Arms V2, MEMORY, ROLE, BOTH. Fits: season 2024 (scores 2025-10..12), seasons 2024-25 before
2026-01-01 (scores 2026-01..04), seasons 2024 and 2025 (scores 2026-10..). No price is an input.
Writes one row per scored player-game with every arm's expected shots to
``artifacts/analysis/nhl/sog_hgb_count_model/memory_role_2026-12-01/predictions.pkl``.

    ./bin/python backend/nhl/scripts/research_nhl_sog_memory_role.py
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
from backend.nhl.sog_hgb_features import BASE_KW, FEATURES, build, normalize_logs  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/sog_hgb_count_model/memory_role_2026-12-01"
HALF_LIVES = (10, 30, 80)
MEMORY = [f"{c}_hl{h}" for h in HALF_LIVES for c in ("sog60", "toi")]
ROLE = ["toi_last1", "toi_last3", "toi_hl30_role", "pp_last1", "pp_last3", "pp_hl30", "toi_up", "pp_up"]
ARMS = {"V2": FEATURES, "MEMORY": FEATURES + MEMORY, "ROLE": FEATURES + ROLE, "BOTH": FEATURES + MEMORY + ROLE}


def add_inputs(frame: pd.DataFrame) -> pd.DataFrame:
    """Strict-prior MEMORY and ROLE columns on ``sog_hgb_features.build``'s rows (one per clean player-game)."""
    f = frame.sort_values(["player_id", "game_date", "game_id"]).reset_index(drop=True)
    by = f.groupby("player_id", sort=False)
    ew = lambda col, h: by[col].transform(lambda s: s.shift(1).ewm(halflife=h).mean())  # noqa: E731
    f["pp_toi_minutes"] = f.pp_toi_minutes.fillna(0)
    for h in HALF_LIVES:
        f[f"toi_hl{h}"] = ew("toi_minutes", h)
        f[f"sog60_hl{h}"] = ew("shots_on_goal", h) / f[f"toi_hl{h}"] * 60
    for col, name in (("toi_minutes", "toi"), ("pp_toi_minutes", "pp")):
        f[f"{name}_last1"] = by[col].shift(1)
        f[f"{name}_last3"] = by[col].transform(lambda s: s.shift(1).rolling(3, min_periods=1).mean())
    f["toi_hl30_role"], f["pp_hl30"] = f.toi_hl30, ew("pp_toi_minutes", 30)
    f["toi_up"] = np.log(f.toi_last1 / f.toi_hl30)
    f["pp_up"] = f.pp_last1 - f.pp_hl30
    return f


def main() -> int:
    logs, pos = research.pull()
    f = add_inputs(build(normalize_logs(logs), pos))
    f = f[f.toi_avg_10.notna() & f.shrunk_lambda_180.notna()].reset_index(drop=True)
    f["date"] = f.game_date.dt.strftime("%Y-%m-%d")
    out = []
    for window, train, test in (
            ("2025-10..12", f.season.eq(2024), f.season.eq(2025) & f.date.lt("2026-01-01")),
            ("2026-01..04", f.season.isin([2024, 2025]) & f.date.lt("2026-01-01"), f.season.eq(2025) & f.date.ge("2026-01-01")),
            ("2026-10..", f.season.isin([2024, 2025]), f.season.eq(2026))):
        a, b = f[train], f[test].copy()
        for arm, cols in ARMS.items():
            b[arm] = HistGradientBoostingRegressor(**BASE_KW).fit(a[cols].astype(float).to_numpy(), a.shots_on_goal.to_numpy(int)).predict(b[cols].astype(float).to_numpy())
        out.append(b.assign(window=window))
        print(window, "train", len(a), "test", len(b), b.date.min(), b.date.max(), flush=True)
    OUT.mkdir(parents=True, exist_ok=True)
    pd.concat(out)[["window", "date", "game_id", "player_id", "shots_on_goal", "is_home", "is_defense", *ARMS, *FEATURES, *MEMORY, *ROLE]] \
        .loc[:, lambda d: ~d.columns.duplicated()].to_pickle(OUT / "predictions.pkl")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
