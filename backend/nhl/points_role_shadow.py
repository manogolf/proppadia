"""NHL Points line-role shadow: live capture per production Points HGB capture (operator 2026-11-21).

The frozen role model (``freeze_nhl_points_role_shadow.py``) is the production
goals + assists recipe plus the line-role inputs of ``points_role_features``.
For each production Points capture (``artifacts/operational/nhl/points_hgb_shadow/
.../captured_at=*``) it reads the same ``features.csv`` and the same captured
official skater logs, adds the role inputs (positions from ``nhl.players``,
read-only), scores with the production scorer's ``score`` and writes
``artifacts/operational/nhl/points_role_shadow/<same relative path>/``
(``predictions.csv``, ``manifest.json``). It never blocks or changes production.
Graded against production and the market at Points 0.5 by
``scripts/grade_nhl_points_role_shadow.py``.
"""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import joblib
import pandas as pd
import psycopg

from backend.nhl import points_role_features as prf

ROOT = Path(__file__).resolve().parents[2]
FROZEN_DIR = ROOT / "artifacts/analysis/nhl/points_hgb_pp_corrected_refit/role_shadow_2026-11-21"
CONTRACT_PATH = FROZEN_DIR / "shadow_contract.json"
CAPTURE_ROOT = ROOT / "artifacts/operational/nhl/points_hgb_shadow"
OUTPUT_ROOT = ROOT / "artifacts/operational/nhl/points_role_shadow"


def _sha(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def load_model() -> tuple[dict, dict]:
    contract = json.loads(CONTRACT_PATH.read_text())
    artifact = FROZEN_DIR / contract["fitted_artifact"]
    if _sha(artifact) != contract["fitted_artifact_sha256"]:
        raise RuntimeError("POINTS_ROLE_ARTIFACT_HASH_DRIFT")
    if contract.get("calibration_layer") != "NONE" or contract.get("production_status") != "SHADOW":
        raise RuntimeError("POINTS_ROLE_CONTRACT_MISMATCH")
    model = joblib.load(artifact)
    if list(model["feature_columns"]) != list(contract["feature_columns"]):
        raise RuntimeError("POINTS_ROLE_FEATURE_CONTRACT_MISMATCH")
    return model, contract


def positions(dsn: str) -> pd.Series:
    with psycopg.connect(dsn, prepare_threshold=None) as c, c.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cur.execute("SELECT player_id::bigint, position FROM nhl.players WHERE position IN ('F','D')")
        rows = cur.fetchall()
    return pd.Series({int(p): int(pos == "D") for p, pos in rows})


def score_capture(capture_path: Path, is_defense: pd.Series, model: dict | None = None) -> pd.DataFrame:
    """Role-shadow predictions for one production capture."""
    from backend.nhl.scripts import score_nhl_points_hgb_shadow as scorer
    capture_path = Path(capture_path)
    model = model or load_model()[0]
    features = pd.read_csv(capture_path / "features.csv", float_precision="round_trip")
    logs = pd.read_csv(capture_path / "source_input_02_official_skater_logs.csv").rename(columns={"canonical_season": "season"})
    season = int(logs.season.max()) if len(logs) else None
    targets = features.assign(season=season)[["game_id", "player_id", "game_date", "season"]]
    roles = prf.role_inputs(targets, logs, is_defense)
    frame = features.merge(roles, on=["game_id", "player_id"], how="left", validate="one_to_one")
    return scorer.score(frame, model)


def capture(capture_path: Path, *, dsn: str, output_root: Path = OUTPUT_ROOT) -> dict:
    capture_path = Path(capture_path)
    rel = capture_path.resolve().relative_to(CAPTURE_ROOT.resolve())
    destination = Path(output_root) / rel
    if (destination / "manifest.json").is_file():
        return {"status": "NOOP_ALREADY_CAPTURED", "path": str(destination)}
    model, contract = load_model()
    predictions = score_capture(capture_path, positions(dsn), model)
    production = pd.read_csv(capture_path / "predictions.csv")
    destination.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".role.incomplete.", dir=destination.parent))
    predictions.assign(model=contract["shadow_model_id"], model_identity_sha256=contract["model_identity_sha256"]).to_csv(
        staging / "predictions.csv", index=False)
    manifest = {"contract": "NHL_POINTS_ROLE_SHADOW_V1", "shadow_model_id": contract["shadow_model_id"],
                "model_identity_sha256": contract["model_identity_sha256"],
                "role_feature_module_sha256": _sha(ROOT / "backend/nhl/points_role_features.py"),
                "module_sha256": _sha(Path(__file__)), "production_capture": str(rel),
                "production_features_sha256": _sha(capture_path / "features.csv"),
                "production_predictions_sha256": _sha(capture_path / "predictions.csv"),
                "rows": int(len(predictions)), "production_rows": int(len(production)),
                "calibration_layer": "NONE",
                "captured_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                "predictions_sha256": _sha(staging / "predictions.csv")}
    (staging / "manifest.json").write_text(json.dumps(manifest, indent=1) + "\n")
    os.replace(staging, destination)
    return {"status": "CAPTURED", "path": str(destination), "rows": int(len(predictions))}
