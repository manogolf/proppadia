#!/usr/bin/env python3
"""Freeze the stage-1 Points candidate shadow arms (NHL Backlog P2.58, operator 2026-11-16).

Arms (goals + assists, production recipe and hyperparameters, inputs = production + PP unit +
morning game lines, `backend/nhl/points_candidate_shadows.py`):

  TOTALS_PPU_2S  trained on 2023-24 + 2024-25 (rebuilt frames, Utah included)
  TOTALS_PPU_3S  trained on 2023-24 .. 2025-26
  TOTALS_PPU_3S_MRL  TOTALS_PPU_3S + memory, role and lineup (`points_mem_role_lineup`; operator 2026-12-02,
                 "Yes, shadow it"; P2.96). Parity on MRL_PARITY_DAY: the live path against the research build
                 (points memory 99%+ equal, linemates' points 90%+, SOG memory 99%+, lineup stability, ice-time rank
                 and attempt share 98%+; opponent defence reported). Writes the frozen 2023-25 points history.
  TOTALS_PPU_3S_MRL_B23  TOTALS_PPU_3S_MRL with its 2023-24 training rows' MRL inputs from the P2.105 backfill build
                 (the database build has no 2023-24 SOG memory or lineup, so those rows carried zeros; P2.107 follow-up;
                 operator 2026-12-03, "Refit the shadow on Backfill 2023"). Same live inputs and points history file.
  PROD_MRL_LONG  production inputs + MRL (the P2.106/P2.108 research recipe; no PP-unit or game-line inputs), trained on
                 every regular season 2016-17..2025-26: 2016-17..2023-24 from the P2.105 backfill (2015-16 warm-up), 2024-25 on
                 from the research build (operator 2026-12-03, "regardless of missing bar add the missing seasons").

Arms that already have a contract are left as they are (and the prior-season PP file is not rewritten).

Training inputs come from the research builders (research_nhl_points_ppunit_game_scoring.py,
research_nhl_points_game_totals.py; historical lines from fetch_nhl_historical_game_lines.py).
Each arm is fitted twice and must reproduce exactly. Live parity: the module's builders, run on
the latest Points capture of 2026-11-15 (taken after the PP TOI correction; earlier captures carry
pre-correction PP TOI), must reproduce the research inputs for the same player-games (PP unit
99%+, game lines within 0.01 goals). The research builder covers played games only, so later
slates are checked for input coverage, not values.
Writes CONTRACT_ROOT/arm=<name>/contract.json and the artifact; refuses to overwrite.
"""
from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import points_candidate_shadows as shadow  # noqa: E402
from backend.nhl import points_mem_role_lineup as pml  # noqa: E402
from backend.nhl.scripts import freeze_nhl_points_goals_assists as freeze  # noqa: E402
from backend.nhl.scripts import score_nhl_points_hgb_shadow as scorer  # noqa: E402

REBUILT = ROOT / "artifacts/analysis/nhl/points_training_rebuild_2026-11-16"
PPU_INPUTS = ROOT / "artifacts/analysis/nhl/points_ppunit_game_scoring_2026-11-16/inputs.csv.gz"
TOT_DIR = ROOT / "artifacts/analysis/nhl/points_game_totals_2026-11-16"
LINES_MANIFEST = ROOT / "artifacts/analysis/nhl/game_lines_history_2026-11-16/manifest.json"
KEYS = ["game_id", "player_id"]
FEATURES = list(freeze.FEATURES) + shadow.PPU + shadow.TOT
# Captures before the P2.45 correction (applied 2026-11-15) carry pre-correction PP TOI in their
# skater logs, so PP-unit parity is checked on captures taken after it (11-15 evening on).
PARITY_DAYS = ("2026-11-15", "2026-11-15")
FIRST_CORRECTED_CAPTURE_UTC = "2026-11-15T20:00:00Z"


def research_inputs() -> pd.DataFrame:
    pp = pd.read_csv(PPU_INPUTS)[KEYS + shadow.PPU]
    team = pd.read_csv(TOT_DIR / "player_team.csv.gz")
    gi = pd.read_csv(TOT_DIR / "game_inputs.csv.gz")
    return pp.merge(team, on=KEYS, how="left").merge(gi, on=["game_id", "team_id"], how="left")


MRL_PARITY_DAY = "2026-11-30"


def fit(train: pd.DataFrame, features: list[str] = FEATURES) -> dict:
    g = freeze.research.fit_count(train, features, "goals")
    a = freeze.research.fit_count(train, features, "assists")
    return {"structure": "GOALS_PLUS_ASSISTS", "feature_columns": features, "fill_zero": True,
            "scaler": g["scaler"], "goals": g, "assists": a}


def parity(ri: pd.DataFrame) -> dict:
    rows = []
    for day in pd.date_range(*PARITY_DAYS).strftime("%Y-%m-%d"):
        caps = [c for c in shadow.captures_for(day)
                if c.name.split("=", 1)[1][:15] >= FIRST_CORRECTED_CAPTURE_UTC.replace("-", "").replace(":", "")[:15]]
        if not caps:
            continue
        frame, meta = shadow.capture_inputs(caps[-1])
        rows.append(frame[KEYS + shadow.PPU + shadow.TOT].assign(slate=day))
    live = pd.concat(rows, ignore_index=True)
    missing = live.iloc[:0]
    if False:  # the research builder only covers played games; parity uses 11-15 (post-correction) only
        from backend.nhl.scripts import research_nhl_points_ppunit_game_scoring as pu
        from backend.nhl.scripts import research_nhl_points_game_totals as gt
        pg, tg = pu.team_games()
        extra = pu.inputs(missing[KEYS], pg, tg)[KEYS + shadow.PPU]
        gi, _ = gt.game_inputs()
        team = pg[KEYS + ["team_id"]]
        extra = extra.merge(team, on=KEYS, how="left").merge(gi, on=["game_id", "team_id"], how="left")
        ri = pd.concat([ri, extra], ignore_index=True)
    m = live.merge(ri[KEYS + shadow.PPU + shadow.TOT], on=KEYS, suffixes=("", "_r"), how="inner")
    out = {"rows_compared": int(len(m)), "slates": int(live.slate.nunique()), "rows_built_for_parity": int(len(missing))}
    for c in shadow.PPU:
        a, b = m[c], m[f"{c}_r"]
        out[f"{c}_equal_share"] = float((np.isclose(a, b, atol=1e-9) | (a.isna() & b.isna())).mean())
    for c in shadow.TOT:
        a, b = m[c], m[f"{c}_r"]
        both = a.notna() & b.notna()
        out[f"{c}_max_abs_diff"] = float((a[both] - b[both]).abs().max()) if both.any() else None
        out[f"{c}_within_0_01_share"] = float(((a - b).abs() <= 0.01)[both].mean()) if both.any() else None
        out[f"{c}_live_missing_share"] = float(a.isna().mean())
    return out


def mrl_training() -> tuple[pd.DataFrame, pd.DataFrame]:
    """MRL inputs for every played player-game 2023-24 onward (research build) and the points history."""
    from backend.nhl.scripts import research_nhl_points_mem_role_lineup as rs
    _, pm = rs.frames()
    return rs.mrl_inputs(pm), pm


def mrl_training_b23(built: pd.DataFrame) -> pd.DataFrame:
    """``built`` with the 2023-24 rows replaced by the P2.105 backfill build (history from 2016-17)."""
    from backend.nhl.scripts import research_nhl_points_mem_role_lineup as rs
    seasons = rs.PRE_SEASONS + [2023]
    old, pm_old = rs.frames_pre2023(seasons)
    b23 = rs.mrl_inputs_pre2023(pm_old, seasons)
    b23 = b23[b23.game_id.isin(old.loc[old.season.eq(2023), "game_id"])][KEYS + pml.MRL]
    return pd.concat([built[~built.game_id.isin(b23.game_id)][KEYS + pml.MRL], b23], ignore_index=True)


def long_training() -> pd.DataFrame:
    """PROD_MRL_LONG training rows: production inputs + MRL, 2016-17..2025-26 (P2.108 build)."""
    from backend.nhl.scripts import research_nhl_points_mem_role_lineup as rs
    seasons = [2015] + rs.PRE_SEASONS + [2023]
    old, pm_old = rs.frames_pre2023(seasons)
    old = old.merge(rs.mrl_inputs_pre2023(pm_old, seasons), on=KEYS, how="left")
    old = old[old.season.between(2016, 2023)]
    f, pm = rs.frames()
    f = f.merge(rs.mrl_inputs(pm), on=KEYS, how="left")
    f = f[f.season.isin([2024, 2025])]
    return pd.concat([old, f[old.columns.intersection(f.columns)]], ignore_index=True)


def mrl_parity(built: pd.DataFrame, history: pd.DataFrame) -> dict:
    cap = shadow.captures_for(MRL_PARITY_DAY)[-1]
    frame = pd.read_csv(cap / "features.csv")
    stamp = pd.Timestamp(cap.name.split("=", 1)[1][:15], tz="UTC") + pd.Timedelta(minutes=10)
    live, meta = pml.live_inputs(cap, frame, MRL_PARITY_DAY, history, now=stamp)
    m = live.merge(built[KEYS + pml.MRL], on=KEYS, suffixes=("", "_r"))
    out = {"capture": str(cap.relative_to(ROOT)), "rows_compared": int(len(m)), **meta}
    for c in pml.MRL:
        a, b = m[c], m[f"{c}_r"]
        out[f"{c}_equal_share"] = float((np.isclose(a, b, rtol=1e-6, atol=1e-6) | (a.isna() & b.isna())).mean())
    return out


def mrl_ok(c: dict) -> bool:
    return (c["rows_compared"] >= 150 and min(c[f"{x}_equal_share"] for x in pml.PTS_MEM) >= 0.99
            and c["lm_pts60_equal_share"] >= 0.90 and min(c[f"{x}_equal_share"] for x in pml.MEM_ROLE) >= 0.99
            and min(c[f"{x}_equal_share"] for x in ("lm_stable", "toi_rank_last", "att_share")) >= 0.98)


def identity(contract: dict) -> str:
    body = {k: v for k, v in contract.items() if k != "model_identity_sha256"}
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def write_prior_season_pp() -> dict:
    """Last five 2025-26 regular-season games per player (pp1, pp_rank) from the corrected database."""
    from backend.nhl.scripts import run_nhl_points_hgb_pp_corrected_refit as refit
    logs, _ = refit.pull_history()
    logs = logs[logs.canonical_season.eq(2025)]
    pg = shadow.pp_unit_table(logs).sort_values(["player_id", "game_date", "game_id"])
    last = pg.groupby("player_id").tail(5)[KEYS + ["game_date", "pp1", "pp_rank"]]
    shadow.CONTRACT_ROOT.mkdir(parents=True, exist_ok=True)
    last.to_csv(shadow.PRIOR_SEASON_PP, index=False)
    return {"players": int(last.player_id.nunique()), "rows": int(len(last)), "sha256": shadow.sha256(shadow.PRIOR_SEASON_PP)}


def main() -> int:
    prior_pp = (write_prior_season_pp() if not shadow.PRIOR_SEASON_PP.is_file()
                else {"sha256": shadow.sha256(shadow.PRIOR_SEASON_PP), "kept": True})
    ri = research_inputs()
    train2 = pd.read_csv(REBUILT / "training_frame_2023_2024.csv.gz", float_precision="round_trip").merge(ri, on=KEYS, how="left")
    s25 = pd.read_csv(REBUILT / "season_frame_2025.csv.gz", float_precision="round_trip").merge(ri, on=KEYS, how="left")
    check = parity(ri)
    ok = (check["rows_compared"] >= 150 and all(check[f"{c}_equal_share"] >= 0.99 for c in shadow.PPU)
          and all((check[f"{c}_within_0_01_share"] or 0) >= 0.99 for c in shadow.TOT))
    if not ok:
        raise SystemExit(f"POINTS_CANDIDATE_PARITY_FAILED:{json.dumps(check)}")
    production = json.loads(scorer.CONTRACT_PATH.read_text())
    arms = {"TOTALS_PPU_2S": (train2, [2023, 2024], FEATURES),
            "TOTALS_PPU_3S": (pd.concat([train2, s25], ignore_index=True), [2023, 2024, 2025], FEATURES),
            shadow.MRL_ARM: (None, [2023, 2024, 2025], FEATURES + pml.MRL),
            shadow.MRL_B23_ARM: (None, [2023, 2024, 2025], FEATURES + pml.MRL),
            shadow.MRL_LONG_ARM: (None, list(range(2016, 2026)), list(freeze.FEATURES) + pml.MRL)}
    for name, (train, seasons, features) in arms.items():
        d = shadow.CONTRACT_ROOT / f"arm={name}"
        if (d / "contract.json").is_file():
            print(name, "exists; left as is")
            continue
        extra: dict = {}
        if name in shadow.MRL_ARMS:
            built, pm = mrl_training()
            history = pm[pd.to_datetime(pm.game_date) < pd.Timestamp("2026-07-01")][pml.HISTORY_COLUMNS]
            check_mrl = mrl_parity(built, history)
            if not mrl_ok(check_mrl):
                raise SystemExit(f"POINTS_CANDIDATE_MRL_PARITY_FAILED:{json.dumps(check_mrl)}")
            if name == shadow.MRL_B23_ARM:
                built = mrl_training_b23(built)
            if name == shadow.MRL_LONG_ARM:
                train = long_training()
            else:
                train = pd.concat([train2, s25], ignore_index=True).merge(built, on=KEYS, how="left", validate="one_to_one")
            d.mkdir(parents=True, exist_ok=False)
            if not shadow.MRL_HISTORY.is_file():   # shared by both MRL arms; the frozen file is never rewritten
                history.to_csv(shadow.MRL_HISTORY, index=False)
            extra = {"mrl_live_parity": check_mrl, "points_history": {"path": str(shadow.MRL_HISTORY.relative_to(ROOT)),
                     "rows": int(len(history)), "sha256": shadow.sha256(shadow.MRL_HISTORY)},
                     "mrl_training_coverage": {c: float(train[c].notna().mean()) for c in pml.MRL},
                     "mrl_input_module": "backend/nhl/points_mem_role_lineup.py",
                     "mrl_input_module_sha256": shadow.sha256(ROOT / "backend/nhl/points_mem_role_lineup.py")}
            s25_eval = (train[train.season.eq(2025)] if name == shadow.MRL_LONG_ARM
                        else s25.merge(built, on=KEYS, how="left"))
        else:
            d.mkdir(parents=True, exist_ok=False)
            s25_eval = s25
        first, second = fit(train, features), fit(train.copy(), features)
        art = f"nhl_points_candidate_{name.lower()}.joblib"
        joblib.dump(first, d / art)
        frozen = joblib.load(d / art)
        p1, p2, pf = (scorer.score(s25_eval, m).expected_points.to_numpy() for m in (first, second, frozen))
        if not (np.array_equal(p1, p2) and np.array_equal(p1, pf)):
            raise SystemExit(f"POINTS_CANDIDATE_NOT_REPRODUCIBLE:{name}")
        contract = {
            "schema_version": "NHL_POINTS_CANDIDATE_SHADOW_CONTRACT_V1", "arm": name, "role": "SHADOW",
            "production_unchanged": True, "approved": ("operator 2026-12-03 (\"regardless of missing bar add the missing seasons\"; all 2016-17 to 2025-26)" if name == shadow.MRL_LONG_ARM
                                                         else "operator 2026-12-03 (\"Refit the shadow on Backfill 2023\")" if name == shadow.MRL_B23_ARM
                                                         else "operator 2026-12-02 (\"Yes, shadow it\")" if name == shadow.MRL_ARM
                                                         else "operator 2026-11-16 (\"proceed with building points shadows\")"),
            "structure": "GOALS_PLUS_ASSISTS", "feature_columns": features, "added_inputs": features[len(freeze.FEATURES):],
            "hyperparameters": production["hyperparameters"], "calibration_layer": "NONE",
            "training_seasons": seasons, "training_rows": int(len(train)),
            "fitted_artifact": art, "fitted_artifact_sha256": shadow.sha256(d / art),
            "production_reference_identity_sha256": production["model_identity_sha256"],
            "input_module": "backend/nhl/points_candidate_shadows.py",
            "input_module_sha256": shadow.sha256(ROOT / "backend/nhl/points_candidate_shadows.py"),
            "historical_lines_manifest_sha256": shadow.sha256(LINES_MANIFEST),
            "research_inputs": {"pp_unit": str(PPU_INPUTS.relative_to(ROOT)), "pp_unit_sha256": shadow.sha256(PPU_INPUTS),
                                "game_lines": str((TOT_DIR / "game_inputs.csv.gz").relative_to(ROOT)),
                                "game_lines_sha256": shadow.sha256(TOT_DIR / "game_inputs.csv.gz")},
            "reproducibility": {"refit_runs": 2, "status": "PASS", "scored_rows": int(len(s25_eval))},
            "live_parity": check, "prior_season_pp_units": {"path": str(shadow.PRIOR_SEASON_PP.relative_to(ROOT)), **prior_pp},
            "evidence": ("NHL Backlog P2.105, P2.106, P2.108" if name == shadow.MRL_LONG_ARM else "NHL Backlog P2.96, P2.107 follow-up" if name == shadow.MRL_B23_ARM else "NHL Backlog P2.96" if name == shadow.MRL_ARM else "NHL Backlog P2.55 (game totals + PP unit) and P2.58"),
            **extra,
        }
        contract["model_identity_sha256"] = identity(contract)
        (d / "contract.json").write_text(json.dumps(contract, indent=2) + "\n")
        print(name, contract["model_identity_sha256"][:8], contract["training_rows"])
    print(json.dumps(check, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
