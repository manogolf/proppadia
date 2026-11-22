#!/usr/bin/env python3
"""Freeze the NHL Saves M2 shadow parameters (operator 2026-11-21, "Shadow M2").

Fits ``saves_mixture_shadow.fit_params`` on the 2025 regular season's starters,
with V1's frozen shots model and strict-prior features (``saves_refit_model``),
from one read-only research snapshot of the 2024-2025 skater and goalie logs.
Fits twice and requires identical parameters; writes
``artifacts/analysis/nhl/saves_refit_2026-11-01/frozen_m2_2026-11-21/``
(params.json with its identity, the training starters and their hash).

    ./bin/python backend/nhl/scripts/freeze_nhl_saves_mixture_m2.py
"""
from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import psycopg

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import saves_mixture_shadow as m2  # noqa: E402
from backend.nhl import saves_production  # noqa: E402
from backend.nhl import saves_refit_model as srm  # noqa: E402
from backend.nhl.database_access import database_url  # noqa: E402
from backend.nhl.scripts.run_nhl_points_hgb_pp_corrected_refit import research_env  # noqa: E402

TRAIN_SEASON = 2025


def load() -> tuple[pd.DataFrame, pd.DataFrame, str]:
    with psycopg.connect(database_url("research", environ=research_env()), prepare_threshold=None) as c, c.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cur.execute("SELECT transaction_timestamp()")
        snapshot = cur.fetchone()[0].isoformat()
        cur.execute("""SELECT g.season, g.game_date, l.game_id::bigint, l.team_id, g.home_team_id, g.away_team_id, l.shots_on_goal
                       FROM nhl.skater_game_logs_raw l JOIN nhl.games g USING(game_id)
                       WHERE g.season IN (%s, %s) AND substring(g.game_id::text,5,2) = '02'""", (TRAIN_SEASON - 1, TRAIN_SEASON))
        logs = pd.DataFrame(cur.fetchall(), columns=["season", "game_date", "game_id", "team_id", "home_team_id",
                                                     "away_team_id", "shots_on_goal"])
        cur.execute("""SELECT g.season, l.game_id::bigint, l.player_id::bigint, l.team_id, g.game_date, l.toi_minutes,
                              l.saves, l.shots_faced, l.goals_allowed, l.start_flag
                       FROM nhl.goalie_game_logs_raw l JOIN nhl.games g USING(game_id)
                       WHERE g.season IN (%s, %s) AND substring(g.game_id::text,5,2) = '02'""", (TRAIN_SEASON - 1, TRAIN_SEASON))
        goalies = pd.DataFrame(cur.fetchall(), columns=["season", "game_id", "player_id", "team_id", "game_date", "toi",
                                                        "saves", "shots", "goals_allowed", "start_flag"])
    logs["shots_on_goal"] = pd.to_numeric(logs.shots_on_goal, errors="coerce")
    for col in ("toi", "saves", "shots", "goals_allowed"):
        goalies[col] = pd.to_numeric(goalies[col], errors="coerce")
    goalies["shots"] = goalies.shots.fillna(goalies.saves + goalies.goals_allowed).where(goalies.toi > 0)
    return logs, goalies, snapshot


def training_rows(logs: pd.DataFrame, goalies: pd.DataFrame, v1: dict) -> pd.DataFrame:
    team = srm.team_features(srm.team_games(logs))
    rates = srm.save_rates(goalies.drop(columns=["start_flag", "goals_allowed", "team_id"]))
    st = goalies[goalies.start_flag.astype(str).str.lower().isin(["true", "t", "1"]) & goalies.season.eq(TRAIN_SEASON)]
    st = st.merge(rates[["player_id", "game_id", "save_rate"]], on=["player_id", "game_id"]).merge(
        team.drop(columns=["season", "game_date"]), on=["game_id", "team_id"], how="inner")
    st = st.dropna(subset=["save_rate", "league_spg_to_date", *srm.SHOT_FEATURES, "saves", "toi"])
    st["v1_expected_saves"] = srm.expected_saves(v1, st)
    return st[["season", "game_date", "game_id", "player_id", "team_id", "toi", "saves", "v1_expected_saves"]].sort_values(
        ["game_date", "game_id", "player_id"]).reset_index(drop=True)


def main() -> int:
    v1, contract = saves_production.load_refit()
    logs, goalies, snapshot = load()
    st = training_rows(logs, goalies, v1)
    fits = [m2.fit_params(st.v1_expected_saves / v1["scale"], st.saves, st.toi, v1["scale"]) for _ in range(2)]
    if fits[0] != fits[1]:
        raise RuntimeError("SAVES_M2_REFIT_NOT_REPRODUCIBLE")
    m2.FROZEN_DIR.mkdir(parents=True, exist_ok=True)
    rows_path = m2.FROZEN_DIR / "training_starters_2025.csv.gz"
    st.to_csv(rows_path, index=False, float_format="%.17g")
    params = {"model_id": m2.MODEL_ID, **fits[0], "calibration_layer": "NONE", "train_season": TRAIN_SEASON,
              "pulled_toi_minutes": m2.PULLED_TOI_MINUTES, "shadow_lines": list(m2.SHADOW_LINES),
              "v1_model_identity_sha256": contract["model_identity_sha256"], "history_snapshot_utc": snapshot,
              "training_starters_csv_sha256_uncompressed": hashlib.sha256(
                  st.to_csv(index=False, float_format="%.17g").encode()).hexdigest(),
              "reproducible_refits_identical": True}
    params["model_identity_sha256"] = m2.identity_digest(params)
    m2.PARAMS_PATH.write_text(json.dumps(params, indent=1) + "\n")
    m2.load_params()
    print("NHL_SAVES_M2_FROZEN=" + json.dumps({k: (round(v, 6) if isinstance(v, float) else v) for k, v in params.items()
                                               if k not in ("shadow_lines",)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
