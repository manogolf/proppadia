#!/usr/bin/env python3
"""SOG bundle: memory and role + morning game lines + PP unit (NHL Backlog P2.75; read-only research).

Arms, V2's recipe (``BASE_KW``) on P2.74's three fits: V2, MR (memory and role), MR_PPU, MR_TOT,
MR_TOT_PPU, and CARD (MR_TOT_PPU + the actual starting card: an upper bound, 2025-26 only).
Seasons 2023-24..2025-26 use the research files the SOG candidate shadows were frozen on
(``freeze_nhl_sog_candidate_shadows.research_inputs``); 2026 uses ``points_candidate_shadows`` as the
shadows do (game lines mostly from 11-01; missing otherwise). Writes
``artifacts/analysis/nhl/sog_hgb_count_model/memory_role_2026-12-01/bundle_predictions.pkl``.

    ./bin/python backend/nhl/scripts/research_nhl_sog_bundle.py
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import points_candidate_shadows as pcs  # noqa: E402
from backend.nhl.scripts import freeze_nhl_sog_candidate_shadows as freeze  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research  # noqa: E402
from backend.nhl.sog_candidate_shadows import CARD  # noqa: E402
from backend.nhl.sog_hgb_features import BASE_KW, FEATURES, build, normalize_logs  # noqa: E402
from backend.nhl.sog_memory_role import MEM_ROLE, add_inputs  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/sog_hgb_count_model/memory_role_2026-12-01"
KEYS = ["game_id", "player_id"]
MR = FEATURES + MEM_ROLE
ARMS = {"V2": FEATURES, "MR": MR, "MR_PPU": MR + pcs.PPU, "MR_TOT": MR + pcs.TOT, "MR_TOT_PPU": MR + pcs.TOT + pcs.PPU}
CARD_ARM = MR + pcs.TOT + pcs.PPU + CARD


def live_inputs(frame: pd.DataFrame, logs: pd.DataFrame) -> pd.DataFrame:
    """PP unit and game lines for the 2026 rows, built as the shadows build them."""
    f = frame[frame.season.eq(2026)].copy()
    f["game_date"] = f.date
    lg = logs[logs.season.ge(2025)].assign(team_id=lambda d: np.where(d.is_home.astype(bool), d.home_team_id, d.away_team_id))
    f["team_id"] = np.where(f.is_home.eq(1), f.home_team_id, f.away_team_id)
    out = f[KEYS + ["team_id"]].merge(pcs.pp_unit_inputs(f, lg[lg.game_type.astype(str).str.zfill(2).eq("02")]), on=KEYS, how="left")
    games = f[["game_id", "home_team_id", "away_team_id", "date"]].drop_duplicates("game_id")
    lines = [pcs.game_line_inputs(g, pcs.morning_observation(d)) for d, g in games.groupby("date")]
    return out.merge(pd.concat(lines), on=["game_id", "team_id"], how="left")[KEYS + pcs.TOT + pcs.PPU]


def main() -> int:
    logs, pos = research.pull()
    logs = normalize_logs(logs)
    f = add_inputs(build(logs, pos))
    f = f[f.toi_avg_10.notna() & f.shrunk_lambda_180.notna()].reset_index(drop=True)
    f["date"] = f.game_date.dt.strftime("%Y-%m-%d")
    past = freeze.research_inputs()
    past = past[~past.game_id.isin(f.game_id[f.season.eq(2026)])]
    extra = pd.concat([past, live_inputs(f, logs)], ignore_index=True)
    f = f.merge(extra, on=KEYS, how="left", validate="one_to_one").merge(freeze.card_inputs(f), on=KEYS, how="left")
    print(f.groupby("season")[pcs.TOT + pcs.PPU + CARD].apply(lambda g: g.notna().mean().round(2)).to_string())
    out = []
    for window, train, test in (
            ("2025-10..12", f.season.eq(2024), f.season.eq(2025) & f.date.lt("2026-01-01")),
            ("2026-01..04", f.season.isin([2024, 2025]) & f.date.lt("2026-01-01"), f.season.eq(2025) & f.date.ge("2026-01-01")),
            ("2026-10..", f.season.isin([2024, 2025]), f.season.eq(2026))):
        a, b = f[train], f[test].copy()
        arms = {**ARMS, **({"CARD": CARD_ARM} if not window.startswith("2026-10") else {})}
        for arm, cols in arms.items():
            b[arm] = HistGradientBoostingRegressor(**BASE_KW).fit(a[cols].astype(float).to_numpy(), a.shots_on_goal.to_numpy(int)).predict(b[cols].astype(float).to_numpy())
        out.append(b.assign(window=window))
        print(window, len(a), len(b), flush=True)
    r = pd.concat(out)
    r[["window", "date", *KEYS, "shots_on_goal", *[c for c in [*ARMS, "CARD"] if c in r], *pcs.TOT]].to_pickle(OUT / "bundle_predictions.pkl")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
