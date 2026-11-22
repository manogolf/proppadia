#!/usr/bin/env python3
"""Freeze the NHL Points line-role shadow (operator 2026-11-21, "Build line-role input").

Production goals + assists recipe (``score_nhl_points_hgb_shadow.CONTRACT_PATH``:
same training frame 2023-24, hyperparameters and inputs) plus the line-role
inputs of ``backend/nhl/points_role_features.py`` built from official skater
logs (one read-only research snapshot; positions from ``nhl.players``). Fitted
twice from the written CSV; both refits and the saved artifact must agree.
Writes ``artifacts/analysis/nhl/points_hgb_pp_corrected_refit/role_shadow_2026-11-21/``
with the 2025 holdout comparison against production (Points 0.5 leads; the
operator paper-trades 0.5). Shadow only: production is unchanged.

    ./bin/python backend/nhl/scripts/freeze_nhl_points_role_shadow.py
"""
from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
import psycopg
from scipy.stats import poisson

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import points_role_features as prf  # noqa: E402
from backend.nhl.database_access import database_url  # noqa: E402
from backend.nhl.scripts import research_nhl_points_goal_assist as research  # noqa: E402
from backend.nhl.scripts import research_nhl_points_hgb_month_end_refit as base  # noqa: E402
from backend.nhl.scripts import score_nhl_points_hgb_shadow as scorer  # noqa: E402
from backend.nhl.scripts.run_nhl_points_hgb_pp_corrected_refit import research_env  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/points_hgb_pp_corrected_refit/role_shadow_2026-11-21"
ARTIFACT = "nhl_points_goals_assists_role_r2.joblib"
MODEL_ID = "NHL_POINTS_GOALS_ASSISTS_ROLE_R2"
KEYS = ["game_id", "player_id"]


def sha(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def read_logs(seasons: tuple[int, ...]) -> tuple[pd.DataFrame, pd.Series, str]:
    with psycopg.connect(database_url("research", environ=research_env()), prepare_threshold=None) as c, c.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cur.execute("SELECT transaction_timestamp()")
        snapshot = cur.fetchone()[0].isoformat()
        cur.execute("""SELECT g.season::int, l.game_id::bigint, g.game_date, l.player_id::bigint, l.team_id::int,
                              l.toi_minutes, l.pp_toi_minutes
                       FROM nhl.skater_game_logs_raw l JOIN nhl.games g USING(game_id)
                       WHERE g.season = ANY(%s) AND substring(g.game_id::text,5,2) = '02'""", (list(seasons),))
        logs = pd.DataFrame(cur.fetchall(), columns=prf.LOG_COLUMNS)
        cur.execute("SELECT player_id::bigint, position FROM nhl.players WHERE position IN ('F','D')")
        pos = pd.DataFrame(cur.fetchall(), columns=["player_id", "position"])
    return logs, pos.set_index("player_id").position.eq("D").astype(int), snapshot


def with_roles(frame: pd.DataFrame, logs: pd.DataFrame, is_defense: pd.Series) -> pd.DataFrame:
    targets = frame.assign(game_date=frame.slate_date)[["game_id", "player_id", "game_date", "season"]]
    roles = prf.role_inputs(targets, logs, is_defense)
    out = frame.merge(roles, on=KEYS, how="left", validate="one_to_one")
    if len(out) != len(frame):
        raise RuntimeError("POINTS_ROLE_FRAME_ROWS_CHANGED")
    return out


def fit_pair(train: pd.DataFrame, features: list[str]) -> dict:
    g = research.fit_count(train, features, "goals")
    a = research.fit_count(train, features, "assists")
    return {"structure": "GOALS_PLUS_ASSISTS", "feature_columns": features, "fill_zero": True,
            "scaler": g["scaler"], "goals": g, "assists": a}


def main() -> int:
    production = json.loads(scorer.CONTRACT_PATH.read_text())
    src = scorer.CONTRACT_PATH.parent
    features = list(production["feature_columns"]) + prf.ROLE_FEATURES
    logs, is_defense, snapshot = read_logs((2023, 2024, 2025))
    OUT.mkdir(parents=True, exist_ok=True)
    train = with_roles(pd.read_csv(src / "training_frame_2023_2024.csv.gz", float_precision="round_trip"), logs, is_defense)
    hold = with_roles(pd.read_csv(src / "holdout_frame_2025.csv.gz", float_precision="round_trip"), logs, is_defense)
    train_path, hold_path = OUT / "training_frame_2023_2024_role.csv.gz", OUT / "holdout_frame_2025_role.csv.gz"
    train.to_csv(train_path, index=False, float_format="%.17g")
    hold.to_csv(hold_path, index=False, float_format="%.17g")
    train = pd.read_csv(train_path, float_precision="round_trip")
    hold = pd.read_csv(hold_path, float_precision="round_trip")
    first, second = fit_pair(train, features), fit_pair(train.copy(), features)
    joblib.dump(first, OUT / ARTIFACT)
    frozen = joblib.load(OUT / ARTIFACT)
    p1, p2, pf = (scorer.score(hold, m).expected_points.to_numpy() for m in (first, second, frozen))
    prod = scorer.score(hold, joblib.load(scorer.MODEL_PATH)).expected_points.to_numpy()
    pred_path = OUT / "frozen_holdout_predictions_2025.csv"
    hold[KEYS].assign(expected_points=pf).to_csv(pred_path, index=False, float_format="%.17g")
    evals = {}
    for line in (0.5, 1.5, 2.5):
        y = (hold.realized_points > line).astype(float).to_numpy()
        r = base.paired_bootstrap(base.log_loss_rows(poisson.sf(int(line), pf), y),
                                  base.log_loss_rows(poisson.sf(int(line), prod), y), hold.slate_date.astype(str).to_numpy())
        evals[str(line)] = {"diff_x1000": round(r["mean_diff"] * 1e3, 2), "ci": [round(c * 1e3, 2) for c in r["ci95"]]}
    contract = {
        "schema_version": "NHL_POINTS_RESEARCH_SHADOW_CONTRACT_V1", "research_model_id": "NHL_POINTS_COUNT_HGB_V1",
        "shadow_model_id": MODEL_ID, "authority": "SHADOW_ONLY", "structure": "GOALS_PLUS_ASSISTS",
        "structure_semantics": production["structure_semantics"], "training_seasons": [2023, 2024],
        "training_rows": int(len(train)), "training_source_frame_sha256": sha(train_path),
        "holdout_frame_sha256": sha(hold_path), "feature_columns": features,
        "base_production_model_identity_sha256": production["model_identity_sha256"],
        "role_feature_module": "backend/nhl/points_role_features.py",
        "role_feature_module_sha256": sha(ROOT / "backend/nhl/points_role_features.py"),
        "role_history_snapshot_utc": snapshot, "positions": "nhl.players position F/D",
        "hyperparameters": production["hyperparameters"], "calibration_layer": "NONE",
        "missing_value_policy": production["missing_value_policy"],
        "fitted_artifact": ARTIFACT, "fitted_artifact_sha256": sha(OUT / ARTIFACT),
        "scorer": "backend/nhl/scripts/score_nhl_points_hgb_shadow.py (score)",
        "freezer": "backend/nhl/scripts/freeze_nhl_points_role_shadow.py",
        "freezer_sha256": sha(Path(__file__).resolve()),
        "holdout_2025_vs_production_x1000": evals,
        "reproducibility": {"refit_runs": 2, "max_abs_diff_between_refits": float(np.abs(p1 - p2).max()),
                            "max_abs_diff_vs_frozen": float(np.abs(p1 - pf).max()), "holdout_rows": int(len(hold)),
                            "frozen_prediction_sha256": sha(pred_path),
                            "status": "PASS" if np.array_equal(p1, p2) and np.array_equal(p1, pf) else "FAIL"},
        "production_status": "SHADOW"}
    if contract["reproducibility"]["status"] != "PASS":
        raise SystemExit("POINTS_ROLE_REFIT_NOT_REPRODUCIBLE")
    body = json.dumps(contract, sort_keys=True, separators=(",", ":"), default=str).encode()
    contract["model_identity_sha256"] = hashlib.sha256(body).hexdigest()
    (OUT / "shadow_contract.json").write_text(json.dumps(contract, indent=2) + "\n")
    print("NHL_POINTS_ROLE_SHADOW_FROZEN=" + json.dumps({"identity": contract["model_identity_sha256"][:8],
                                                         "holdout_vs_production_x1000": evals,
                                                         "role_coverage_train": round(float(train.rank_prev.notna().mean()), 3)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
