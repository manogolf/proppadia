"""SOG longer-memory and recent-role inputs (NHL Backlog P2.74).

From each player's earlier regular-season games only (TOI > 0, SOG recorded, any season held):

- MEMORY: SOG per 60 and minutes, exponentially decayed with half-lives of 10, 30 and 80 games;
- ROLE: last-game and last-3 minutes and PP minutes, 30-game decayed minutes and PP minutes,
  log(last-game / 30-game minutes), last-game minus 30-game PP minutes.

Shared by the research script, the freeze and the SOG candidate shadow ``SOG_MEM_ROLE``.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

HALF_LIVES = (10, 30, 80)
MEMORY = [f"{c}_hl{h}" for h in HALF_LIVES for c in ("sog60", "toi")]
ROLE = ["toi_last1", "toi_last3", "toi_hl30_role", "pp_last1", "pp_last3", "pp_hl30", "toi_up", "pp_up"]
MEM_ROLE = MEMORY + ROLE
HISTORY_COLUMNS = ["player_id", "game_id", "game_date", "toi_minutes", "pp_toi_minutes", "shots_on_goal"]


def add_inputs(frame: pd.DataFrame) -> pd.DataFrame:
    """Strict-prior MEMORY and ROLE columns on rows that are one clean player-game each."""
    f = frame.sort_values(["player_id", "game_date", "game_id"]).reset_index(drop=True)
    by = f.groupby("player_id", sort=False)
    f["pp_toi_minutes"] = f.pp_toi_minutes.fillna(0)
    by = f.groupby("player_id", sort=False)
    ew = lambda col, h: by[col].transform(lambda s: s.shift(1).ewm(halflife=h).mean())  # noqa: E731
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


def clean_history(logs: pd.DataFrame) -> pd.DataFrame:
    """Regular-season player-games with ice time and recorded shots, in the HISTORY_COLUMNS shape."""
    d = logs[HISTORY_COLUMNS].copy()
    for c in ("toi_minutes", "pp_toi_minutes", "shots_on_goal"):
        d[c] = pd.to_numeric(d[c], errors="coerce").astype(float)
    d = d[d.game_id.astype("int64").astype(str).str[4:6].eq("02") & d.toi_minutes.gt(0) & d.shots_on_goal.notna()]
    d["game_date"] = pd.to_datetime(d.game_date)
    return d


def target_inputs(targets: pd.DataFrame, history: pd.DataFrame, current: pd.DataFrame) -> pd.DataFrame:
    """MEM_ROLE for upcoming player-games (game_id, player_id, game_date) from the frozen earlier
    seasons plus this season's logs before the slate (the current file wins on a repeated game)."""
    day = pd.Timestamp(targets.game_date.iloc[0])
    logs = pd.concat([clean_history(current), clean_history(history)], ignore_index=True)
    logs = logs.drop_duplicates(["player_id", "game_id"], keep="first")
    logs = logs[logs.game_date.lt(day) & logs.player_id.isin(targets.player_id)]
    t = targets[["game_id", "player_id"]].assign(game_date=day, toi_minutes=np.nan, pp_toi_minutes=np.nan,
                                                 shots_on_goal=np.nan, target=1.0)
    f = add_inputs(pd.concat([logs.assign(target=0.0), t], ignore_index=True))
    return f.loc[f.target.eq(1), ["game_id", "player_id", *MEM_ROLE]].reset_index(drop=True)
