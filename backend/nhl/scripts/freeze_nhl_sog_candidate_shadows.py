#!/usr/bin/env python3
"""Freeze the SOG candidate shadow arms (NHL Backlog P2.60; operator 2026-11-20: "SOG PP-unit shadow").

Arms (V2 recipe and hyperparameters, `sog_hgb_features.BASE_KW`, no calibration), trained on V2's own
frozen training frame (2024-25 + 2025-26, `frozen_2026-11-15/training_frame.csv.gz`) plus:

  SOG_PPU       PP unit
  SOG_TOT_PPU   morning game lines + PP unit
  SOG_CARD_TOT  morning game lines + the starting lineup card (operator 2026-11-24, "Build candidate
                anyway"): PP1 in the first 60 PP seconds, line or pair number from first-period 5v5
                time, linemates' sog60_20 (`build_nhl_starting_lineups_history.py`, P2.44)

  SOG_MR_LINEUP memory and role plus lineup inputs (`sog_lineup_inputs`; operator 2026-12-02, "Yes, shadow
                it"; P2.82): linemates, ice-time rank, attempt share and opponent defence from shift charts and
                play-by-play. Writes the per-game cache the live path extends. Parity: the live path on
                LINEUP_PARITY_DAY against the database build (linemate stability, ice-time rank and attempt
                share 98%+ equal; inputs that depend on tonight's lineup are reported, since training used who
                dressed and the live path uses tonight's candidate list).

  SOG_MR_LINEUP_OUT SOG_MR_LINEUP plus top teammate out (`sog_teammate_out`; operator 2026-12-02, "Yes, shadow
                it"; P2.89). Parity: the live path on LINEUP_PARITY_DAY against the database build (out_top3 95%+
                equal; the live path sees only absences in the candidate rows and the watch's lineup-out list).

  SOG_MEM_ROLE  longer memory and recent role (`sog_memory_role`; operator 2026-12-01, "Yes, shadow
                it"; P2.74), from the corrected logs of 2023-24..2025-26 (research login, read-only),
                which are saved beside its contract for the live inputs. Parity: the live path on
                MEM_PARITY_DAY reproduces the database build (99%+ within 1e-6 relative).

Only arms without a contract are frozen; existing arms are left as they are.

Training inputs are the research builders' (the same files the Points candidate arms were frozen
on and the P2.60 research used). Checks before writing, else no arm is written:
- the frame reproduces V2's recorded training_frame_sha256;
- V2's recipe refit on the frame reproduces V2's frozen predictions exactly (so the arms differ from
  V2 only by the added inputs);
- each arm fitted twice gives identical predictions, and the saved artifact reloads to the same;
- live parity: `sog_candidate_shadows.capture_inputs` on the 2026-11-15 run taken after the PP TOI
  correction reproduces the research inputs for the same player-games (PP unit 99%+, game lines
  within 0.01 goals on 99%+).
Writes CONTRACT_ROOT/arm=<name>/contract.json and the artifact; refuses to overwrite.
"""
from __future__ import annotations

import hashlib
import json
import shutil
import sys
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import points_candidate_shadows as pcs  # noqa: E402
from backend.nhl import sog_candidate_shadows as shadow  # noqa: E402
from backend.nhl.sog_hgb_count_model import MODEL_VERSIONS  # noqa: E402
from backend.nhl import sog_memory_role as mem  # noqa: E402
from backend.nhl import sog_lineup_inputs as lineup  # noqa: E402
from backend.nhl import sog_teammate_out as tout  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research  # noqa: E402
from backend.nhl.sog_hgb_features import BASE_KW, FEATURES  # noqa: E402

V2_ID, V2_CONTRACT, V2_SHA = MODEL_VERSIONS["V2"]
V2_DIR = V2_CONTRACT.parent
PPU_INPUTS = ROOT / "artifacts/analysis/nhl/points_ppunit_game_scoring_2026-11-16/inputs.csv.gz"
TOT_DIR = ROOT / "artifacts/analysis/nhl/points_game_totals_2026-11-16"
STARTING = ROOT / "artifacts/analysis/nhl/sog_deployment_input_2026-11-24/starting_lines_2023_2026.pkl"
APPROVED = {"SOG_PPU": "operator 2026-11-20 (\"SOG PP-unit shadow\")",
            "SOG_TOT_PPU": "operator 2026-11-20 (\"SOG PP-unit shadow\")",
            "SOG_CARD_TOT": "operator 2026-11-24 (\"Build candidate anyway\")",
            "SOG_MEM_ROLE": "operator 2026-12-01 (\"Yes, shadow it\")",
            "SOG_MR_LINEUP": "operator 2026-12-02 (\"Yes, shadow it\")",
            "SOG_MR_LINEUP_OUT": "operator 2026-12-02 (\"Yes, shadow it\")"}
KEYS = ["game_id", "player_id"]
PARITY_DAY = "2026-11-15"
MEM_PARITY_DAY = "2026-11-30"
LINEUP_PARITY_DAY = "2026-11-30"
FIRST_CORRECTED_CAPTURE = "20261115T200000"


def research_inputs() -> pd.DataFrame:
    pp = pd.read_csv(PPU_INPUTS)[KEYS + shadow.PPU]
    team = pd.read_csv(TOT_DIR / "player_team.csv.gz")
    gi = pd.read_csv(TOT_DIR / "game_inputs.csv.gz")
    return team.merge(gi, on=["game_id", "team_id"], how="left").merge(pp, on=KEYS, how="outer")[KEYS + shadow.TOT + shadow.PPU]


def card_inputs(frame: pd.DataFrame) -> pd.DataFrame:
    """Training card from the shift-chart starting lineup; linemates' rate = their sog60_20 in the V2 frame."""
    st = pd.read_pickle(STARTING).astype({"game_id": "int64", "player_id": "int64"})
    st["pp1_start"] = st.pp1.astype(float)
    st["unit_no_start"] = pd.to_numeric(st.unit.astype(str).str[1:], errors="coerce")
    rate = frame.astype({"game_id": "int64", "player_id": "int64"}).set_index(KEYS).sog60_20
    mates = st[KEYS + ["mates"]].explode("mates").dropna()
    mates["r"] = rate.reindex(pd.MultiIndex.from_arrays([mates.game_id, mates.mates.astype("int64")])).to_numpy()
    st = st.merge(mates.groupby(KEYS).r.mean().rename("mate_sog60_start").reset_index(), on=KEYS, how="left")
    return st[KEYS + shadow.CARD]


def v2_frame() -> tuple[pd.DataFrame, dict]:
    contract = json.loads(V2_CONTRACT.read_text())
    frame = pd.read_csv(V2_DIR / contract["training_frame_file"], float_precision="round_trip")
    text = frame[KEYS + ["shots_on_goal"] + FEATURES].to_csv(index=False, float_format="%.17g")
    if hashlib.sha256(text.encode()).hexdigest() != contract["training_frame_sha256"]:
        raise SystemExit("SOG_CANDIDATE_V2_FRAME_SHA_MISMATCH")
    if pcs.sha256(V2_DIR / contract["fitted_artifact"]) != V2_SHA:
        raise SystemExit("SOG_CANDIDATE_V2_ARTIFACT_SHA_MISMATCH")
    return frame, contract


def fit(train: pd.DataFrame, columns: list[str]) -> HistGradientBoostingRegressor:
    return HistGradientBoostingRegressor(**BASE_KW).fit(train[columns].astype(float).to_numpy(),
                                                         train.shots_on_goal.to_numpy(int))


def parity() -> dict:
    caps = [c for c in shadow.runs_for(PARITY_DAY)
            if c.name.split("=", 1)[1][:15] >= FIRST_CORRECTED_CAPTURE
            and (shadow.RUNS_ROOT / shadow.run_id_of(c) / "sog_hgb_features.csv").is_file()]
    if not caps:
        raise SystemExit("SOG_CANDIDATE_NO_PARITY_RUN")
    cap = caps[-1]
    live, _ = shadow.capture_inputs(shadow.RUNS_ROOT / shadow.run_id_of(cap), cap, PARITY_DAY)
    m = live[KEYS + shadow.PPU + shadow.TOT].merge(research_inputs(), on=KEYS, suffixes=("", "_r"), how="inner")
    out = {"run_id": shadow.run_id_of(cap), "live_rows": int(len(live)), "rows_compared": int(len(m))}
    for c in shadow.PPU:
        a, b = m[c], m[f"{c}_r"]
        out[f"{c}_equal_share"] = float((np.isclose(a, b, atol=1e-9) | (a.isna() & b.isna())).mean())
    for c in shadow.TOT:
        a, b = m[c], m[f"{c}_r"]
        both = a.notna() & b.notna()
        out[f"{c}_within_0_01_share"] = float(((a - b).abs() <= 0.01)[both].mean()) if both.any() else None
        out[f"{c}_live_missing_share"] = float(a.isna().mean())
    return out


def mem_role_inputs() -> pd.DataFrame:
    """MEM_ROLE for every clean player-game in the database; also the history rows saved for the live path."""
    logs, _ = research.pull()
    hist = mem.clean_history(logs)
    return mem.add_inputs(hist)


def mem_parity(built: pd.DataFrame) -> dict:
    """The live path (run's logs + frozen history) against the database build on MEM_PARITY_DAY."""
    cap = [c for c in shadow.runs_for(MEM_PARITY_DAY)
           if (shadow.RUNS_ROOT / shadow.run_id_of(c) / "sog_hgb_features.csv").is_file()][-1]
    live, _ = shadow.capture_inputs(shadow.RUNS_ROOT / shadow.run_id_of(cap), cap, MEM_PARITY_DAY)
    m = live[KEYS + mem.MEM_ROLE].merge(built[KEYS + mem.MEM_ROLE], on=KEYS, suffixes=("", "_d"))
    out = {"run_id": shadow.run_id_of(cap), "rows_compared": int(len(m))}
    for c in mem.MEM_ROLE:
        a, b = m[c], m[f"{c}_d"]
        out[f"{c}_equal_share"] = float((np.isclose(a, b, rtol=1e-6, atol=1e-6) | (a.isna() & b.isna())).mean())
    return out


def lineup_inputs() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """LINEUP for every database player-game (research builders), and the per-game cache for the live path."""
    from backend.nhl.scripts import research_nhl_sog_pbp_inputs as pbp
    from backend.nhl.sog_hgb_features import build, normalize_logs
    att, fo, shifts = pbp.load()
    pg, lm = pbp.per_game(att, fo, shifts), lineup.linemates(shifts)
    logs, pos = research.pull()
    f = build(normalize_logs(logs), pos)
    f = f[f.toi_avg_10.notna() & f.shrunk_lambda_180.notna()].reset_index(drop=True)
    return lineup.add_lineup(pbp.add_inputs(f, pg), lm), pg, lm


def lineup_parity(built: pd.DataFrame) -> dict:
    cap = [c for c in shadow.runs_for(LINEUP_PARITY_DAY)
           if (shadow.RUNS_ROOT / shadow.run_id_of(c) / "sog_hgb_features.csv").is_file()][-1]
    live, _ = shadow.capture_inputs(shadow.RUNS_ROOT / shadow.run_id_of(cap), cap, LINEUP_PARITY_DAY)
    li, meta = lineup.target_inputs(live, LINEUP_PARITY_DAY)
    m = li.merge(built[KEYS + lineup.LINEUP], on=KEYS, suffixes=("", "_d"))
    out = {"run_id": shadow.run_id_of(cap), "rows_compared": int(len(m)), "cache_update": {k: v for k, v in meta.items() if k != "coverage"}}
    for c in lineup.LINEUP:
        a, b = m[c], m[f"{c}_d"]
        out[f"{c}_equal_share"] = float((np.isclose(a, b, rtol=1e-6, atol=1e-6) | (a.isna() & b.isna())).mean())
    return out


def out_inputs() -> pd.DataFrame:
    """Teammate-out inputs for every database player-game (who actually played)."""
    logs, _ = research.pull()
    return tout.teammate_out(logs)


def out_parity(built: pd.DataFrame) -> dict:
    cap = [c for c in shadow.runs_for(LINEUP_PARITY_DAY)
           if (shadow.RUNS_ROOT / shadow.run_id_of(c) / "sog_hgb_features.csv").is_file()][-1]
    live, _ = shadow.capture_inputs(shadow.RUNS_ROOT / shadow.run_id_of(cap), cap, LINEUP_PARITY_DAY)
    li, meta = tout.live_inputs(live, LINEUP_PARITY_DAY)
    m = li.merge(built[KEYS + tout.OUT_INPUTS], on=KEYS, suffixes=("", "_d"))
    out = {"run_id": shadow.run_id_of(cap), "rows_compared": int(len(m)), **{k: v for k, v in meta.items() if k != "coverage"}}
    for c in tout.OUT_INPUTS:
        a, b = m[c], m[f"{c}_d"]
        out[f"{c}_equal_share"] = float((np.isclose(a, b, rtol=1e-6, atol=1e-6) | (a.isna() & b.isna())).mean())
    return out


def identity(contract: dict) -> str:
    body = {k: v for k, v in contract.items() if k != "model_identity_sha256"}
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def main() -> int:
    frame, v2 = v2_frame()
    v2_model = joblib.load(V2_DIR / v2["fitted_artifact"])
    x = frame[FEATURES].astype(float).to_numpy()
    if not np.array_equal(fit(frame, FEATURES).predict(x), v2_model.predict(x)):
        raise SystemExit("SOG_CANDIDATE_V2_REFIT_DIFFERS")
    train = frame.merge(research_inputs(), on=KEYS, how="left", validate="one_to_one")
    train = train.merge(card_inputs(frame), on=KEYS, how="left", validate="one_to_one")
    built = mem_role_inputs()
    train = train.merge(built[KEYS + mem.MEM_ROLE], on=KEYS, how="left", validate="one_to_one")
    lineup_built = out_built = None
    if not all((shadow.CONTRACT_ROOT / f"arm={a}" / "contract.json").is_file() for a in ("SOG_MR_LINEUP", "SOG_MR_LINEUP_OUT")):
        lineup_built, lineup_pg, lineup_lm = lineup_inputs()
        train = train.merge(lineup_built[KEYS + lineup.LINEUP].drop_duplicates(KEYS), on=KEYS, how="left", validate="one_to_one")
    if not (shadow.CONTRACT_ROOT / "arm=SOG_MR_LINEUP_OUT" / "contract.json").is_file():
        out_built = out_inputs()
        train = train.merge(out_built[KEYS + tout.OUT_INPUTS], on=KEYS, how="left", validate="one_to_one")
    coverage = {c: float(train[c].notna().mean()) for c in shadow.PPU + shadow.TOT + shadow.CARD + mem.MEM_ROLE
                + (lineup.LINEUP if lineup_built is not None else []) + (tout.OUT_INPUTS if out_built is not None else [])}
    check = parity()
    ok = (check["rows_compared"] >= 150 and all(check[f"{c}_equal_share"] >= 0.99 for c in shadow.PPU)
          and all((check[f"{c}_within_0_01_share"] or 0) >= 0.99 for c in shadow.TOT))
    if not ok:
        raise SystemExit(f"SOG_CANDIDATE_PARITY_FAILED:{json.dumps(check)}")
    for name, added in shadow.ARM_INPUTS.items():
        columns = FEATURES + added
        d = shadow.CONTRACT_ROOT / f"arm={name}"
        if (d / "contract.json").is_file():
            print(name, "exists; left as is")
            continue
        d.mkdir(parents=True, exist_ok=False)
        mem_check = None
        if name == "SOG_MEM_ROLE":
            h = built[mem.HISTORY_COLUMNS].assign(game_date=built.game_date.dt.strftime("%Y-%m-%d"))
            h[h.game_id.astype("int64").floordiv(1_000_000).le(2025)].to_csv(shadow.MEM_ROLE_HISTORY, index=False, float_format="%.17g")
            mem_check = mem_parity(built)
            if mem_check["rows_compared"] < 150 or min(mem_check[f"{c}_equal_share"] for c in mem.MEM_ROLE) < 0.99:
                shutil.rmtree(d)
                raise SystemExit(f"SOG_CANDIDATE_MEM_PARITY_FAILED:{json.dumps(mem_check)}")
        lineup_check = None
        if name == "SOG_MR_LINEUP":
            lineup.CACHE.mkdir(parents=True, exist_ok=True)
            lineup_pg.to_pickle(lineup.CACHE / "per_game.pkl")
            lineup_lm.to_pickle(lineup.CACHE / "linemates.pkl")
            lineup_check = lineup_parity(lineup_built)
            stable = ("lm_stable", "toi_rank_last", "att_share")
            if lineup_check["rows_compared"] < 150 or min(lineup_check[f"{c}_equal_share"] for c in stable) < 0.98:
                shutil.rmtree(d)
                raise SystemExit(f"SOG_CANDIDATE_LINEUP_PARITY_FAILED:{json.dumps(lineup_check)}")
        out_check = None
        if name == "SOG_MR_LINEUP_OUT":
            out_check = out_parity(out_built)
            if out_check["rows_compared"] < 150 or out_check["out_top3_equal_share"] < 0.95:
                shutil.rmtree(d)
                raise SystemExit(f"SOG_CANDIDATE_OUT_PARITY_FAILED:{json.dumps(out_check)}")
        first, second = fit(train, columns), fit(train.copy(), columns)
        art = f"nhl_sog_candidate_{name.lower()}.joblib"
        joblib.dump(first, d / art)
        xa = train[columns].astype(float).to_numpy()
        p1, p2, pf = (m.predict(xa) for m in (first, second, joblib.load(d / art)))
        if not (np.array_equal(p1, p2) and np.array_equal(p1, pf)):
            raise SystemExit(f"SOG_CANDIDATE_NOT_REPRODUCIBLE:{name}")
        contract = {
            "schema_version": "NHL_SOG_CANDIDATE_SHADOW_CONTRACT_V1", "arm": name, "role": "SHADOW",
            "production_unchanged": True, "approved": APPROVED[name], "first_slate": shadow.ARM_FIRST_SLATE.get(name),
            "feature_columns": columns, "added_inputs": added, "hyperparameters": BASE_KW,
            "distribution": "Poisson", "calibration_layer": "NONE",
            "training_frame": str((V2_DIR / v2["training_frame_file"]).relative_to(ROOT)),
            "training_frame_sha256": v2["training_frame_sha256"], "training_seasons": v2["training_seasons"],
            "training_rows": int(len(train)), "training_input_coverage": coverage,
            "training_mean_target": float(train.shots_on_goal.mean()), "training_mean_prediction": float(p1.mean()),
            "fitted_artifact": art, "fitted_artifact_sha256": pcs.sha256(d / art),
            "production_reference": {"model_id": V2_ID, "fitted_artifact_sha256": V2_SHA,
                                     "refit_reproduces_production": True},
            "input_module": "backend/nhl/sog_candidate_shadows.py",
            "input_module_sha256": pcs.sha256(ROOT / "backend/nhl/sog_candidate_shadows.py"),
            "research_inputs": {"pp_unit": str(PPU_INPUTS.relative_to(ROOT)), "pp_unit_sha256": pcs.sha256(PPU_INPUTS),
                                "game_lines": str((TOT_DIR / "game_inputs.csv.gz").relative_to(ROOT)),
                                "game_lines_sha256": pcs.sha256(TOT_DIR / "game_inputs.csv.gz"),
                                **({"starting_lineups": str(STARTING.relative_to(ROOT)), "starting_lineups_sha256": pcs.sha256(STARTING)}
                                   if any(c in added for c in shadow.CARD) else {}),
                                **({"skater_history": str(shadow.MEM_ROLE_HISTORY.relative_to(ROOT)), "skater_history_sha256": pcs.sha256(shadow.MEM_ROLE_HISTORY)}
                                   if mem_check or name in ("SOG_MR_LINEUP", "SOG_MR_LINEUP_OUT") else {}),
                                **({"lineup_cache_at_freeze": {f: pcs.sha256(lineup.CACHE / f) for f in ("per_game.pkl", "linemates.pkl")}}
                                   if lineup_check else {})},
            "prior_season_pp_units": {"path": str(pcs.PRIOR_SEASON_PP.relative_to(ROOT)),
                                      "sha256": pcs.sha256(pcs.PRIOR_SEASON_PP)},
            "reproducibility": {"refit_runs": 2, "status": "PASS", "scored_rows": int(len(train))},
            "live_parity": {**check, **({"memory_role": mem_check} if mem_check else {}), **({"lineup": lineup_check} if lineup_check else {}),
                            **({"teammate_out": out_check} if out_check else {})},
            "evidence": {"SOG_CARD_TOT": "NHL Backlog P2.44", "SOG_MEM_ROLE": "NHL Backlog P2.74",
                         "SOG_MR_LINEUP": "NHL Backlog P2.82", "SOG_MR_LINEUP_OUT": "NHL Backlog P2.89"}.get(name, "NHL Backlog P2.60"),
        }
        contract["model_identity_sha256"] = identity(contract)
        (d / "contract.json").write_text(json.dumps(contract, indent=2) + "\n")
        print(name, contract["model_identity_sha256"][:8], contract["training_rows"])
    print(json.dumps({"coverage": coverage, "parity": check}, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
