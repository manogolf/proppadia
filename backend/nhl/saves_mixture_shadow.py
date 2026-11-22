"""NHL Saves M2 shadow: pulled-starter mixture on the production inputs (operator 2026-11-21, "Shadow M2").

Research: NHL Backlog P2.41 "Level and spread fitted together". Production V1
(``saves_refit_model``) predicts a single negative binomial whose spread is
inflated by the ~5% of starts where the starter is pulled, so both tails are
too fat; its level also runs low. M2 keeps V1's inputs and replaces only the
count distribution:

    base = expected shots against x shrunk save rate   (V1 expected_saves / V1 scale)
    complete game (ice time >= 50 min): NB, mean alpha_c + beta_c * base, variance ratio r_c
    pulled starter (ice time < 50 min): NB, mean a_p * base, variance ratio r_p
    P(saves > L) = (1 - pi) * P_complete + pi * P_pulled

Every parameter is fitted on the 2025 regular season only (``fit_params``,
frozen by ``scripts/freeze_nhl_saves_mixture_m2.py``). No calibration layer.

Shadow only: production, uploads and grading are unchanged. Each new Saves
prediction-only package (MIDDAY / FINAL_PREGAME) gets a shadow package with the
same run_id under ``artifacts/operational/nhl/saves_m2_shadow``, scored at the
market's line range (``SHADOW_LINES``), so grading pairs it with production
exactly. Graded by ``scripts/grade_nhl_saves_m2_shadow.py``.
"""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import nbinom

ROOT = Path(__file__).resolve().parents[2]
MODEL_ID = "NHL_SAVES_PULLED_MIXTURE_M2"
PULLED_TOI_MINUTES = 50.0
# Lines the books quote (Oct-Nov 2026: 14.5-39.5 incl. alternates); V1's ladder is 18.5-30.5.
SHADOW_LINES = tuple(14.5 + i for i in range(26))
FROZEN_DIR = ROOT / "artifacts/analysis/nhl/saves_refit_2026-11-01/frozen_m2_2026-11-21"
PARAMS_PATH = FROZEN_DIR / "params.json"
OUTPUT_ROOT = ROOT / "artifacts/operational/nhl/saves_m2_shadow"
PARAM_KEYS = ("pi", "alpha_c", "beta_c", "r_c", "a_p", "r_p", "v1_scale")


def fit_params(base: np.ndarray, saves: np.ndarray, toi: np.ndarray, v1_scale: float) -> dict:
    """Fit the mixture on one season of starters (base without V1's scale)."""
    base, saves, toi = (np.asarray(a, float) for a in (base, saves, toi))
    pulled = toi < PULLED_TOI_MINUTES
    bc, sc, bp, sp = base[~pulled], saves[~pulled], base[pulled], saves[pulled]
    beta_c, alpha_c = np.polyfit(bc, sc, 1)
    mu_c = alpha_c + beta_c * bc
    a_p = sp.sum() / bp.sum()
    return {"pi": float(pulled.mean()), "alpha_c": float(alpha_c), "beta_c": float(beta_c),
            "r_c": float(((sc - mu_c) ** 2).sum() / mu_c.sum()), "a_p": float(a_p),
            "r_p": float(((sp - a_p * bp) ** 2).sum() / (a_p * bp).sum()), "v1_scale": float(v1_scale),
            "starters": int(len(base)), "pulled_starters": int(pulled.sum())}


def _nb_sf(mu: np.ndarray, ratio: float, line: np.ndarray) -> np.ndarray:
    if ratio <= 1:
        raise RuntimeError("SAVES_M2_VARIANCE_RATIO_NOT_OVERDISPERSED")
    q = 1.0 / ratio
    n = np.asarray(mu, float) * q / (1 - q)
    return nbinom.sf(np.floor(np.asarray(line, float)).astype(int), n, q)


def prob_over(params: dict, v1_expected_saves, line) -> np.ndarray:
    """P(saves > line | named goalie starts) from production V1's expected saves."""
    base = np.asarray(v1_expected_saves, float) / params["v1_scale"]
    mu_c = params["alpha_c"] + params["beta_c"] * base
    if not np.isfinite(base).all() or (mu_c <= 0).any() or (base <= 0).any():
        raise RuntimeError("SAVES_M2_INVALID_BASE")
    return ((1 - params["pi"]) * _nb_sf(mu_c, params["r_c"], line)
            + params["pi"] * _nb_sf(params["a_p"] * base, params["r_p"], line))


def expected_saves(params: dict, v1_expected_saves) -> np.ndarray:
    base = np.asarray(v1_expected_saves, float) / params["v1_scale"]
    return (1 - params["pi"]) * (params["alpha_c"] + params["beta_c"] * base) + params["pi"] * params["a_p"] * base


def _sha(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def identity_digest(params: dict) -> str:
    body = {k: params[k] for k in PARAM_KEYS}
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def load_params(path: Path = PARAMS_PATH) -> dict:
    params = json.loads(Path(path).read_text())
    if params.get("model_id") != MODEL_ID or params.get("calibration_layer") != "NONE":
        raise RuntimeError("SAVES_M2_PARAMS_CONTRACT_MISMATCH")
    if identity_digest(params) != params.get("model_identity_sha256"):
        raise RuntimeError("SAVES_M2_PARAMS_IDENTITY_DRIFT")
    return params


def capture(production_run_dir: Path, *, output_root: Path = OUTPUT_ROOT, params_path: Path = PARAMS_PATH) -> dict:
    """Write the shadow package for one production Saves prediction-only package (idempotent)."""
    production_run_dir = Path(production_run_dir)
    source = production_run_dir / "immutable_conditional_predictions.csv"
    rows = pd.read_csv(source)
    if rows.empty or rows.run_id.nunique() != 1:
        raise RuntimeError("SAVES_M2_SOURCE_NOT_ONE_RUN")
    if set(rows.model.unique()) != {"NHL_SAVES_SHOTS_X_SAVE_RATE_V1"}:
        return {"status": "SKIPPED_SOURCE_MODEL_NOT_V1", "models": sorted(rows.model.unique())}
    params = load_params(params_path)
    run_id = str(rows.run_id.iloc[0])
    rel = production_run_dir.relative_to(production_run_dir.parents[3])   # season=/slate_date=/phase=/run_id=
    destination = Path(output_root) / rel
    if (destination / "manifest.json").is_file():
        return {"status": "NOOP_ALREADY_CAPTURED", "path": str(destination)}
    goalies = rows.drop_duplicates(["game_id", "goalie_id"])[
        ["run_id", "game_id", "goalie_id", "goalie_name", "team", "opponent", "scheduled_start_time_utc", "phase",
         "prediction_timestamp_utc", "input_cutoff_timestamp_utc", "expected_saves"]].rename(
        columns={"expected_saves": "v1_expected_saves"})
    if goalies.groupby(["game_id", "goalie_id"]).size().max() != 1:
        raise RuntimeError("SAVES_M2_SOURCE_DUPLICATE_GOALIE")
    out = goalies.loc[goalies.index.repeat(len(SHADOW_LINES))].reset_index(drop=True)
    out["line"] = np.tile(SHADOW_LINES, len(goalies))
    out["m2_expected_saves"] = expected_saves(params, out.v1_expected_saves)
    out["prob_over"] = prob_over(params, out.v1_expected_saves, out.line)
    out["prob_under"] = 1 - out.prob_over
    if not np.isfinite(out.prob_over).all() or not out.prob_over.between(0, 1).all():
        raise RuntimeError("SAVES_M2_INVALID_PROBABILITY")
    if (out.groupby(["game_id", "goalie_id"]).prob_over.diff().dropna() > 1e-12).any():
        raise RuntimeError("SAVES_M2_LADDER_CROSSING")
    out["model"] = MODEL_ID
    out["model_identity_sha256"] = params["model_identity_sha256"]
    destination.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".m2.incomplete.", dir=destination.parent))
    out.sort_values(["game_id", "goalie_id", "line"]).to_csv(staging / "shadow_predictions.csv", index=False)
    manifest = {"contract": "NHL_SAVES_M2_SHADOW_V1", "model_id": MODEL_ID, "run_id": run_id,
                "model_identity_sha256": params["model_identity_sha256"], "params_sha256": _sha(params_path),
                "module_sha256": _sha(Path(__file__)), "source": str(source.relative_to(ROOT)) if source.is_relative_to(ROOT) else str(source),
                "source_sha256": _sha(source), "goalies": int(len(goalies)), "rows": int(len(out)),
                "lines": list(SHADOW_LINES), "calibration_layer": "NONE",
                "captured_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                "shadow_predictions_sha256": _sha(staging / "shadow_predictions.csv")}
    (staging / "manifest.json").write_text(json.dumps(manifest, indent=1) + "\n")
    os.replace(staging, destination)
    return {"status": "CAPTURED", "path": str(destination), "rows": int(len(out))}
