#!/usr/bin/env python3
"""Starting lineup per team-game from shift charts, 2023-24..2026-27 (research; NHL Backlog P2.44, 2026-11-24).

Operator 2026-11-24: "Build the starting lineup version from shift charts and test it." No source
keeps pregame lineup history (NHL.com replaces one daily article; Daily Faceoff and PuckPedia show
only today; the Internet Archive kept Daily Faceoff pages a few times a month). The full-game units
(`tmp/points_lines_hist/build_actual_lines.py`) number lines by the night's 5v5 ice time, so they
carry benchings, injuries and game script. The starting lineup uses the same grouping on the first
period's 5v5 time and the team's first 60 power-play seconds: the coach's card at puck drop.
A team with under 20 PP seconds in the game takes its previous game's starting PP1 (a team without a
power play still had a PP1 on its card; leaving it empty would leak the game's penalties).

Shifts: `artifacts/analysis/nhl/points_onice_xg_2026-11-16/events.joblib` (official shift charts
2023-25) and `nhl.shiftcharts_shifts` (2026-27). Output (git-ignored):
`artifacts/analysis/nhl/sog_deployment_input_2026-11-24/starting_lines_2023_2026.pkl`.
"""
from __future__ import annotations

import sys
from pathlib import Path

import joblib
import pandas as pd
import psycopg

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl.database_access import database_url  # noqa: E402
from backend.nhl.scripts import research_nhl_dailyfaceoff_accuracy as acc  # noqa: E402
from backend.nhl.scripts.run_nhl_points_hgb_pp_corrected_refit import research_env  # noqa: E402

EVENTS = ROOT / "artifacts/analysis/nhl/points_onice_xg_2026-11-16/events.joblib"
OUT = ROOT / "artifacts/analysis/nhl/sog_deployment_input_2026-11-24/starting_lines_2023_2026.pkl"
EV_UNTIL, PP_FIRST, PP_MIN = 1200, 60, 20


def load_shifts() -> tuple[pd.DataFrame, dict, pd.DataFrame]:
    """Regular-season shifts 2023-24..2026-27 (seconds from puck drop), positions (F/D/G) and games."""
    _, _, S = joblib.load(EVENTS)
    with psycopg.connect(database_url("research", environ=research_env()), prepare_threshold=None) as c, c.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cur.execute("""SELECT s.game_id::bigint, s.player_id::bigint, s.team_id::bigint, (s.period-1)*1200+s.start_sec,
                              (s.period-1)*1200+s.end_sec
                         FROM nhl.shiftcharts_shifts s JOIN nhl.games g USING (game_id)
                        WHERE g.season = 2026 AND substring(g.game_id::text,5,2)='02' AND s.period <= 4 AND s.end_sec > s.start_sec""")
        s26 = pd.DataFrame(cur.fetchall(), columns=["game_id", "player_id", "team_id", "start", "end"])
        cur.execute("SELECT player_id::bigint, position FROM nhl.players")
        pos = {p: ("G" if str(x).upper().startswith("G") else "D" if str(x).upper().startswith("D") else "F")
               for p, x in cur.fetchall()}
        cur.execute("""SELECT game_id::bigint, game_date, season FROM nhl.games
                        WHERE season BETWEEN 2023 AND 2026 AND substring(game_id::text,5,2)='02'""")
        games = pd.DataFrame(cur.fetchall(), columns=["game_id", "game_date", "season"])
    S = pd.concat([S[S.end > S.start], s26], ignore_index=True).astype(
        {"game_id": "int64", "player_id": "int64", "team_id": "int64", "start": "int64", "end": "int64"})
    S = S[S.game_id.astype(str).str[4:6].eq("02")]
    return S, pos, games


def main() -> int:
    S, pos, games = load_shifts()
    L = acc.actual_units(S, pos, ev_until=EV_UNTIL, pp_first=PP_FIRST).merge(games, on="game_id")
    # PP1 fallback: under PP_MIN team PP seconds -> the team's previous game's starting PP1
    L = L.sort_values(["team_id", "game_date", "game_id"])
    team = L.groupby(["team_id", "game_id"], sort=False).agg(game_date=("game_date", "first"), team_pp_sec=("team_pp_sec", "first"),
                                                             pp1_set=("player_id", lambda x: frozenset(x[L.loc[x.index, "pp1"]])))
    team = team.reset_index().sort_values(["team_id", "game_date", "game_id"])
    team["ok"] = team.team_pp_sec >= PP_MIN
    team["card"] = team.pp1_set.where(team.ok)
    team["card"] = team.groupby("team_id").card.transform(lambda s: s.ffill())
    L = L.merge(team[["team_id", "game_id", "card", "ok"]], on=["team_id", "game_id"], how="left")
    L["pp1_fallback"] = ~L.ok
    L["pp1"] = [bool(isinstance(c, frozenset) and p in c) for p, c in zip(L.player_id, L.card)]
    L = L.drop(columns=["card", "ok"])
    OUT.parent.mkdir(parents=True, exist_ok=True)
    L.to_pickle(OUT)
    print(len(L), "player-games; games by season", L.groupby("season").game_id.nunique().to_dict(),
          "; PP1 fallback share of team-games", round(float(L.drop_duplicates(["game_id", "team_id"]).pp1_fallback.mean()), 3))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
