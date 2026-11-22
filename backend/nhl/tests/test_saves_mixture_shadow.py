import json

import numpy as np
import pandas as pd
import pytest

from backend.nhl import saves_mixture_shadow as m2


def _params(tmp_path):
    p = {"model_id": m2.MODEL_ID, "calibration_layer": "NONE", "pi": 0.05, "alpha_c": 1.2, "beta_c": 0.966,
         "r_c": 1.48, "a_p": 0.43, "r_p": 3.57, "v1_scale": 0.9653}
    p["model_identity_sha256"] = m2.identity_digest(p)
    path = tmp_path / "params.json"
    path.write_text(json.dumps(p))
    return p, path


def _package(root, model="NHL_SAVES_SHOTS_X_SAVE_RATE_V1"):
    run = root / "season=2026" / "slate_date=2026-11-22" / "phase=MIDDAY" / "run_id=r1"
    run.mkdir(parents=True)
    rows = []
    for gid, goalie, mu in ((1, 10, 22.0), (2, 20, 27.5)):
        for line in (18.5, 24.5, 30.5):
            rows.append({"run_id": "r1", "game_id": gid, "goalie_id": goalie, "line": line, "expected_saves": mu,
                         "model": model, "goalie_name": f"G{goalie}", "team": "A", "opponent": "B",
                         "scheduled_start_time_utc": "2026-11-23T00:00:00Z", "phase": "MIDDAY",
                         "prediction_timestamp_utc": "t", "input_cutoff_timestamp_utc": "t"})
    pd.DataFrame(rows).to_csv(run / "immutable_conditional_predictions.csv", index=False)
    return run


def test_fit_recovers_mixture_parameters():
    rng = np.random.default_rng(0)
    base = rng.uniform(20, 30, 20000)
    toi = np.where(rng.random(20000) < 0.05, 30.0, 60.0)
    saves = np.where(toi < 50, rng.poisson(0.43 * base), rng.poisson(1.0 + 0.97 * base))
    p = m2.fit_params(base, saves, toi, 0.9653)
    assert abs(p["pi"] - 0.05) < 0.01 and abs(p["beta_c"] - 0.97) < 0.05 and abs(p["a_p"] - 0.43) < 0.02
    assert abs(p["r_c"] - 1.0) < 0.05


def test_probabilities_are_monotone_and_valid(tmp_path):
    p, _ = _params(tmp_path)
    lines = np.array(m2.SHADOW_LINES)
    prob = m2.prob_over(p, np.full(len(lines), 23.0), lines)
    assert (np.diff(prob) < 0).all() and ((prob > 0) & (prob < 1)).all()


def test_identity_drift_is_refused(tmp_path):
    p, path = _params(tmp_path)
    path.write_text(json.dumps({**p, "r_c": 1.3}))
    with pytest.raises(RuntimeError, match="IDENTITY_DRIFT"):
        m2.load_params(path)


def test_capture_writes_same_run_id_package_once(tmp_path):
    _, path = _params(tmp_path)
    run = _package(tmp_path / "saves_prediction_only")
    out = tmp_path / "shadow"
    r = m2.capture(run, output_root=out, params_path=path)
    assert r["status"] == "CAPTURED" and r["rows"] == 2 * len(m2.SHADOW_LINES)
    dest = out / "season=2026" / "slate_date=2026-11-22" / "phase=MIDDAY" / "run_id=r1"
    rows = pd.read_csv(dest / "shadow_predictions.csv")
    assert set(rows.run_id) == {"r1"} and rows.line.min() == 14.5 and rows.line.max() == 39.5
    manifest = json.loads((dest / "manifest.json").read_text())
    assert manifest["calibration_layer"] == "NONE" and manifest["goalies"] == 2
    assert m2.capture(run, output_root=out, params_path=path)["status"] == "NOOP_ALREADY_CAPTURED"


def test_capture_skips_non_v1_source(tmp_path):
    _, path = _params(tmp_path)
    run = _package(tmp_path / "saves_prediction_only", model="NHL_GOALIE_SAVES_PHOENIX_V2")
    assert m2.capture(run, output_root=tmp_path / "shadow", params_path=path)["status"] == "SKIPPED_SOURCE_MODEL_NOT_V1"
