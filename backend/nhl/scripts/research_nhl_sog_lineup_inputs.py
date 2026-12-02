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

OUT = ROOT / "artifacts/analysis/nhl/sog_hgb_count_model/lineup_inputs_2026-12-01"
KEYS = ["game_id", "player_id"]
LINEUP = ["lm_sog60", "lm_present", "lm_stable", "toi_rank_last", "att_share", "opp_top_d_ca60", "opp_depth_d_ca60"]
ARMS = {"V2": FEATURES, "LINEUP": FEATURES + LINEUP, "MR_LINEUP": FEATURES + MEMORY + ROLE + LINEUP}


def linemates(shifts: pd.DataFrame) -> pd.DataFrame:
    """Per player-game: his two teammates with the most shared on-ice seconds, and his total seconds."""
    rows = []
    for (gid, team), s in shifts.groupby(["game_id", "team_id"]):
        pid, st, en = s.player_id.to_numpy(), s.start.to_numpy(), s.end.to_numpy()
        ov = np.clip(np.minimum(en[:, None], en[None]) - np.maximum(st[:, None], st[None]), 0, None)
        players = np.unique(pid)
        ix = np.searchsorted(players, pid)
        m = np.zeros((len(players), len(players)))
        np.add.at(m, (ix[:, None], ix[None]), ov)
        tot = np.diag(m).copy()
        np.fill_diagonal(m, -1)
        top = np.argsort(-m, axis=1)[:, :2]
        for i, p in enumerate(players):
            rows.append((gid, int(team), int(p), int(players[top[i, 0]]), int(players[top[i, 1]]) if len(players) > 2 else -1, tot[i]))
    return pd.DataFrame(rows, columns=["game_id", "team_id", "player_id", "lm1", "lm2", "secs"])


def add_lineup(f: pd.DataFrame, lm: pd.DataFrame) -> pd.DataFrame:
    f = f.sort_values(["player_id", "game_date", "game_id"]).reset_index(drop=True)
    f["team_id"] = np.where(f.is_home.astype(bool), f.home_team_id, f.away_team_id).astype(int)
    f["opp_id"] = np.where(f.is_home.astype(bool), f.away_team_id, f.home_team_id).astype(int)
    lm = lm.merge(f[KEYS + ["is_defense"]], on=KEYS, how="left")
    lm["toi_rank"] = lm.groupby(["game_id", "team_id", "is_defense"]).secs.rank(ascending=False)
    f["prev_gid"] = f.groupby("player_id").game_id.shift(1)
    f["prev2_gid"] = f.groupby("player_id").game_id.shift(2)
    last = lm.set_index(KEYS)[["lm1", "lm2", "toi_rank"]]
    p1 = last.reindex(pd.MultiIndex.from_arrays([f.prev_gid.fillna(-1).astype(int), f.player_id])).to_numpy()
    p2 = last.reindex(pd.MultiIndex.from_arrays([f.prev2_gid.fillna(-1).astype(int), f.player_id])).to_numpy()
    f["toi_rank_last"] = p1[:, 2]
    a1, a2, b1, b2 = p1[:, 0], p1[:, 1], p2[:, 0], p2[:, 1]
    same = ((a1 == b1) | (a1 == b2)).astype(float) + ((a2 == b1) | (a2 == b2)).astype(float)
    f["lm_stable"] = np.where(np.isnan(a1) | np.isnan(b1), np.nan, same)  # 0-2 linemates kept from the game before
    # linemates' SOG per 60 as of tonight: their latest value on or before tonight's date (each row is strictly prior)
    tonight = set(zip(f.game_id, f.player_id))
    rate = f[["player_id", "game_date", "sog60_10"]].dropna().sort_values("game_date")
    vals, present = [], []
    for col in (a1, a2):
        q = pd.DataFrame({"player_id": col, "game_date": f.game_date.to_numpy(), "row": np.arange(len(f))}).dropna()
        q["player_id"] = q.player_id.astype(int)
        q = pd.merge_asof(q.sort_values("game_date"), rate, on="game_date", by="player_id", direction="backward")
        v = np.full(len(f), np.nan)
        v[q.row.to_numpy()] = q.sog60_10.to_numpy()
        vals.append(v)
        present.append(np.array([np.nan if np.isnan(c) else float((g, int(c)) in tonight) for g, c in zip(f.game_id, col)]))
    f["lm_sog60"] = np.nanmean(np.vstack(vals), axis=0)
    f["lm_present"] = np.where(np.isnan(a1), np.nan, np.nan_to_num(present[0]) + np.nan_to_num(present[1]))
    att = f.ev_sog60 + f.pp_sog60 + f.missed60 + f.blocked60
    f["att_share"] = (att / f.cf60).where(f.cf60 > 0)
    # matchup: tonight's opponent defence, ranked by recent minutes
    d = f[f.is_defense.astype(bool)][["game_id", "team_id", "toi_avg_10", "ca60"]].dropna()
    d["r"] = d.groupby(["game_id", "team_id"]).toi_avg_10.rank(ascending=False, method="first")
    top = d[d.r <= 2].groupby(["game_id", "team_id"]).ca60.mean().rename("opp_top_d_ca60")
    rest = d[d.r > 2].groupby(["game_id", "team_id"]).ca60.mean().rename("opp_depth_d_ca60")
    opp = pd.concat([top, rest], axis=1).reset_index().rename(columns={"team_id": "opp_id"})
    return f.merge(opp, on=["game_id", "opp_id"], how="left")


def main() -> int:
    att, fo, shifts = pbp.load()
    pg = pbp.per_game(att, fo, shifts)
    lm = linemates(shifts)
    print("linemate rows", len(lm), "games", lm.game_id.nunique(), flush=True)
    logs, pos = research.pull()
    f = add_memory_role(build(normalize_logs(logs), pos))
    f = f[f.toi_avg_10.notna() & f.shrunk_lambda_180.notna()].reset_index(drop=True)
    f = add_lineup(pbp.add_inputs(f, pg), lm)
    f["date"] = f.game_date.dt.strftime("%Y-%m-%d")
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
