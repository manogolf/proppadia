"""Line-role inputs for the NHL Points model (operator 2026-11-21, "Build line-role input").

Research: NHL Backlog P2.41/P2.39 notes "Points 0.5 toward market parity". The
market prices tonight's role (line, power-play unit) better than the Points
model; a stand-in from official skater logs closed about 2.8 of the 7.5 x1000
gap to BetOnline on the 2025 holdout (R2 set). One definition for training,
freezing and live scoring:

For each skater game, among his team's skaters of the same position group
(forwards, defensemen) in that game:
- ``rank``: ice-time rank (1 = most minutes);
- ``es_rank``: even-strength rank (ice time minus power-play time);
- ``pp_top5``: 1 when his power-play time ranks in the team's top five;
- ``pp_share``: his share of the team's power-play time.

Target inputs (strictly earlier games of the same season; none -> missing):
``rank_prev``, ``rank_l3``, ``es_rank_prev``, ``es_rank_l3``, ``pp_toi_prev``,
``pp_top5_l3``, ``pp_share_l3``.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

ROLE_FEATURES = ["rank_prev", "rank_l3", "pp_toi_prev", "pp_top5_l3", "es_rank_prev", "es_rank_l3", "pp_share_l3"]
LOG_COLUMNS = ["season", "game_id", "game_date", "player_id", "team_id", "toi_minutes", "pp_toi_minutes"]


def game_roles(logs: pd.DataFrame, is_defense: pd.Series) -> pd.DataFrame:
    """Per skater game role measures. ``is_defense``: player_id -> 0/1 (players without one are dropped)."""
    g = logs[LOG_COLUMNS].copy()
    g["toi_minutes"] = pd.to_numeric(g.toi_minutes, errors="coerce")
    g["pp_toi_minutes"] = pd.to_numeric(g.pp_toi_minutes, errors="coerce").fillna(0.0)
    g["is_defense"] = g.player_id.map(is_defense)
    g = g[g.is_defense.notna() & (g.toi_minutes > 0)].copy()
    g["game_date"] = pd.to_datetime(g.game_date)
    group = ["game_id", "team_id", "is_defense"]
    g["rank"] = g.groupby(group).toi_minutes.rank(ascending=False, method="first")
    g["es_rank"] = (g.toi_minutes - g.pp_toi_minutes).groupby([g[c] for c in group]).rank(ascending=False, method="first")
    team_pp = g.groupby(["game_id", "team_id"]).pp_toi_minutes
    g["pp_top5"] = (team_pp.rank(ascending=False, method="first") <= 5).astype(float)
    g["pp_share"] = g.pp_toi_minutes / team_pp.transform("sum").replace(0, np.nan)
    return g.sort_values(["player_id", "season", "game_date", "game_id"]).reset_index(drop=True)


def _history_inputs(roles: pd.DataFrame) -> pd.DataFrame:
    """Inputs available AFTER each game (its own and earlier games, same season)."""
    r = roles.copy()
    by = r.groupby(["player_id", "season"], sort=False)
    last3 = lambda col: by[col].transform(lambda v: v.rolling(3, min_periods=1).mean())
    return pd.DataFrame({
        "player_id": r.player_id, "season": r.season, "game_date": r.game_date,
        "rank_prev": r["rank"], "rank_l3": last3("rank"), "pp_toi_prev": r.pp_toi_minutes,
        "pp_top5_l3": last3("pp_top5"), "es_rank_prev": r.es_rank, "es_rank_l3": last3("es_rank"),
        "pp_share_l3": last3("pp_share")})


def role_inputs(targets: pd.DataFrame, logs: pd.DataFrame, is_defense: pd.Series) -> pd.DataFrame:
    """``targets`` (game_id, player_id, game_date, season) with ROLE_FEATURES from strictly earlier games."""
    t = targets[["game_id", "player_id", "game_date", "season"]].copy()
    t["game_date"] = pd.to_datetime(t.game_date)
    t["_order"] = np.arange(len(t))
    hist = _history_inputs(game_roles(logs, is_defense)).sort_values("game_date")
    out = pd.merge_asof(t.sort_values("game_date"), hist, on="game_date", by=["player_id", "season"],
                        allow_exact_matches=False, direction="backward")
    out = out.sort_values("_order").drop(columns="_order").reset_index(drop=True)
    return out[["game_id", "player_id", *ROLE_FEATURES]]
