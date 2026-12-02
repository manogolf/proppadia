"""SOG top-teammate-out inputs (NHL Backlog P2.89).

Shared by the research script (`scripts/research_nhl_sog_teammate_out.py`), the freeze and the SOG candidate
shadow ``SOG_MR_LINEUP_OUT``. Per team-game: players in the team's previous game (same season) who do not
play tonight, each rated by SOG per game over his last 10 games through that previous game (3+ games).

- ``out_top3``: how many of the previous lineup's top-3 shooters are missing.
- ``out_sog``: the missing players' summed SOG per game.
- ``out_share``: that over the previous lineup's total.

Training uses who actually played. Live (``live_inputs``) treats as missing a previous-game player who is not
in tonight's candidate rows or is on the input watch's lineup-out list (NHL.com injured or scratched; Daily
Faceoff injured reserve, out or day to day), so a late scratch the sources miss is not seen.
"""
from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

KEYS = ["game_id", "player_id"]
OUT_INPUTS = ["out_top3", "out_sog", "out_share"]


def _rated(logs: pd.DataFrame) -> pd.DataFrame:
    g = logs[logs.game_type.eq("02") & logs.toi_minutes.gt(0)].copy()
    g["team_id"] = np.where(g.is_home.astype(bool), g.home_team_id, g.away_team_id).astype(int)
    g = g.sort_values(["player_id", "game_date", "game_id"]).drop_duplicates(KEYS)
    g["sog"] = g.shots_on_goal.fillna(0.0)
    g["rate_after"] = g.groupby("player_id").sog.transform(lambda v: v.rolling(10, min_periods=3).mean())
    return g


def _team_inputs(prev: dict[int, float], tonight: set[int]) -> tuple[int, float, float]:
    ranked = [p for p, v in sorted(prev.items(), key=lambda kv: -np.nan_to_num(kv[1], nan=-1)) if not np.isnan(v)]
    out = set(prev) - tonight
    total = float(np.nansum(list(prev.values())))
    out_sog = float(np.nansum([prev[p] for p in out]))
    return sum(p in out for p in ranked[:3]), out_sog, (out_sog / total if total > 0 else np.nan)


def teammate_out(logs: pd.DataFrame) -> pd.DataFrame:
    """Per player-game (who actually played), the three inputs plus his own rank by the same rating."""
    g = _rated(logs)
    g["rate_before"] = g.groupby("player_id").sog.transform(lambda v: v.shift(1).rolling(10, min_periods=3).mean())
    tg = g[["game_id", "team_id", "game_date", "season"]].drop_duplicates().sort_values(["team_id", "game_date", "game_id"])
    tg["prev_game"] = tg.groupby(["team_id", "season"]).game_id.shift(1)   # no carry across seasons (roster turnover)
    roster = g.groupby(["game_id", "team_id"]).player_id.apply(set).to_dict()
    after = g.set_index(KEYS).rate_after
    rows = []
    for r in tg.dropna(subset=["prev_game"]).itertuples(index=False):
        prev_gid = int(r.prev_game)
        prev = {p: after.get((prev_gid, p), np.nan) for p in roster.get((prev_gid, r.team_id), set())}
        rows.append((r.game_id, r.team_id, *_team_inputs(prev, roster.get((r.game_id, r.team_id), set()))))
    t = pd.DataFrame(rows, columns=["game_id", "team_id", *OUT_INPUTS])
    own = g[KEYS + ["team_id", "rate_before"]].copy()
    own["own_rank"] = own.groupby(["game_id", "team_id"]).rate_before.rank(ascending=False, method="first")
    return own.merge(t, on=["game_id", "team_id"], how="left")[KEYS + OUT_INPUTS + ["own_rank"]]


def lineup_out_ids(slate_date: str) -> tuple[set[int], dict[str, Any]]:
    """Player IDs the input watch lists out or doubtful tonight (empty with a note when unavailable)."""
    try:
        from backend.nhl import input_watch as watch
        listed = watch.lineup_out(slate_date, watch._names_for(slate_date))
        return {int(r["player_id"]) for r in listed}, {"lineup_out_listed": len(listed)}
    except Exception as exc:   # the candidate rows alone still count
        return set(), {"lineup_out_error": f"{type(exc).__name__}: {exc}"[:200]}


def live_inputs(frame: pd.DataFrame, slate_date: str, logs: pd.DataFrame | None = None,
                out_ids: set[int] | None = None) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Tonight's three inputs for the run's rows (``frame``: KEYS, is_home, home_team_id, away_team_id)."""
    if logs is None:
        from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research
        logs, _ = research.pull()
    meta: dict[str, Any] = {}
    if out_ids is None:
        out_ids, meta = lineup_out_ids(slate_date)
    g = _rated(logs[pd.to_datetime(logs.game_date) < pd.Timestamp(slate_date)])
    season = int(g.season.max())
    t = frame[KEYS + ["is_home", "home_team_id", "away_team_id"]].copy()
    t["team_id"] = np.where(t.is_home.astype(bool), t.home_team_id, t.away_team_id).astype(int)
    rows, missing = [], 0
    for team, rows_t in t.groupby("team_id"):
        last = g[g.team_id.eq(team) & g.season.eq(season)]
        if last.empty:
            continue
        prev_gid = int(last.sort_values(["game_date", "game_id"]).game_id.iloc[-1])
        p = last[last.game_id.eq(prev_gid)]
        prev = dict(zip(p.player_id.astype(int), p.rate_after))
        tonight = set(rows_t.player_id.astype(int)) - out_ids
        vals = _team_inputs(prev, tonight)
        missing += len(set(prev) - tonight)
        rows += [(gid, pid, *vals) for gid, pid in zip(rows_t.game_id, rows_t.player_id)]
    out = pd.DataFrame(rows, columns=[*KEYS, *OUT_INPUTS])
    return out, {**meta, "previous_game_players_missing": missing,
                 "coverage": {c: float(out[c].notna().mean()) if len(out) else 0.0 for c in OUT_INPUTS}}
