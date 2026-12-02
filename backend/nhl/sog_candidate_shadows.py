"""SOG candidate shadows (NHL Backlog P2.60; operator 2026-11-20: "SOG PP-unit shadow").

Shadow arms beside production SOG (`NHL_SOG_COUNT_HGB_V2`): V2's own inputs and training frame plus

- ``SOG_PPU``      the PP unit (``pp1_last_game``, ``pp1_share_last5``, ``pp_rank_last_game``);
- ``SOG_TOT_PPU``  the PP unit and the morning game lines (``team_implied_goals``, ``game_total``,
                   ``team_win_p``);
- ``SOG_CARD_TOT`` (operator 2026-11-24, "Build candidate anyway"; P2.44) tonight's lineup card
                   (``pp1_start``, ``unit_no_start``, ``mate_sog60_start``) and the morning game lines.
                   Trained on the starting lineup from shift charts (first-period 5v5 lines, first 60
                   PP seconds); live from the latest Daily Faceoff capture before the run (PP1, line or
                   pair number, linemates' ``sog60_20`` from the run's V2 inputs). First slate 2026-11-23
                   (the first slate whose runs follow a Daily Faceoff capture); a run with no capture
                   before it is left for a later run. RETIRED after slate 2026-12-01: its line number was ranked
                   by first-period ice time, which no projection can know (P2.74).

- ``SOG_MEM_ROLE`` (operator 2026-12-01, "Yes, shadow it"; P2.74) the player's longer shot and minutes
                   memory and recent role (`sog_memory_role`), from this run's skater logs and the frozen
                   2023-24..2025-26 history beside its contract. A run that cannot build them leaves the
                   other arms scored and this one unscored.
- ``SOG_MR_LINEUP`` (operator 2026-12-02, "Yes, shadow it"; P2.82) memory and role plus the lineup inputs
                   (`sog_lineup_inputs`: linemates, ice-time rank, attempt share, opponent defence), rebuilt
                   from the database (research login, read-only), the play-by-play store (missing finished
                   games fetched from the public NHL feed) and shift charts. First slate 2026-12-02. A run
                   that cannot build them leaves the other arms scored and this one unscored.
- ``SOG_MR_LINEUP_OUT`` (operator 2026-12-02, "Yes, shadow it"; P2.89) ``SOG_MR_LINEUP`` plus top teammate
                   out (`sog_teammate_out`: the team's previous-game players missing tonight, from the run's
                   candidate rows and the input watch's lineup-out list). First slate 2026-12-02.

Both inputs are built exactly as for the Points candidate shadows (`points_candidate_shadows`:
PP unit from the capture's skater logs with the frozen previous-season tail; game lines from the
latest non-CLOSING odds observation by 06:30 PT). For each daily run that has a Points capture
(same run_id) the V2 inputs come from that run's ``sog_hgb_features.csv``, so the arm sees the same
V2 features production scored. Player-games V2 cannot score (no clean history) keep production's
formula fallback, as V2 does.

Arms are frozen by ``scripts/freeze_nhl_sog_candidate_shadows.py`` under
``CONTRACT_ROOT/arm=<name>/``. Output per run and arm:
``OUTPUT_ROOT/season=<s>/slate_date=<d>/run_id=<r>/arm=<name>/`` (predictions.csv, summary.json).
Nothing reads these predictions except the grader; production is unchanged.
"""
from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import poisson

from backend.nhl import points_candidate_shadows as pcs
from backend.nhl.sog_hgb_features import FEATURES
from backend.nhl import sog_lineup_inputs as lineup
from backend.nhl import sog_teammate_out as tout
from backend.nhl.sog_memory_role import HISTORY_COLUMNS, MEM_ROLE, target_inputs

ROOT = Path(__file__).resolve().parents[2]
CONTRACT_ROOT = ROOT / "artifacts/analysis/nhl/sog_candidate_shadows_2026-11-20"
RUNS_ROOT = ROOT / "backend/nhl/data/processed/daily_runs"
OUTPUT_ROOT = ROOT / "artifacts/operational/nhl/sog_candidate_shadows"
# retrospective record (operator 2026-12-02, "Yes, backfill"): every current arm on every past run with V2 features, V2 rescored
RETRO_OUTPUT_ROOT = ROOT / "artifacts/operational/nhl/sog_candidate_shadows_retrospective"
SCHEMA = "NHL_SOG_CANDIDATE_SHADOW_V1"
KEYS = ["game_id", "player_id"]
PPU, TOT = pcs.PPU, pcs.TOT
CARD = ["pp1_start", "unit_no_start", "mate_sog60_start"]
ARM_INPUTS = {"SOG_PPU": PPU, "SOG_TOT_PPU": TOT + PPU, "SOG_CARD_TOT": TOT + CARD,
              "SOG_MEM_ROLE": MEM_ROLE, "SOG_MR_LINEUP": MEM_ROLE + lineup.LINEUP,
              "SOG_MR_LINEUP_OUT": MEM_ROLE + lineup.LINEUP + tout.OUT_INPUTS}
MEM_ROLE_HISTORY = CONTRACT_ROOT / "arm=SOG_MEM_ROLE" / "skater_history_2023_2025.csv.gz"
ARM_FIRST_SLATE = {"SOG_CARD_TOT": "2026-11-23", "SOG_MR_LINEUP": "2026-12-02", "SOG_MR_LINEUP_OUT": "2026-12-02"}
ARM_LAST_SLATE = {"SOG_CARD_TOT": "2026-12-01"}   # retired (operator 2026-12-01, "Yes, retire it"); past slates stay graded
DFO_ROOT = ROOT / "artifacts/operational/nhl/projected_lineups/dailyfaceoff"
SKATER_UNITS = ("F1", "F2", "F3", "F4", "D1", "D2", "D3")
LINES = (1.5, 2.5, 3.5)


def runs_on(name: str, slate_date: str, retrospective: bool = False) -> bool:
    """Whether the arm is scored on (and required for grading) this slate; retrospective: every arm not retired."""
    if retrospective:
        return name not in ARM_LAST_SLATE
    return ARM_FIRST_SLATE.get(name, "") <= slate_date <= ARM_LAST_SLATE.get(name, "9999")


def rescore_v2(frame: pd.DataFrame) -> pd.DataFrame:
    """Replace the run's production lambda with V2's on eligible rows (runs before V2 went live carry V1's)."""
    from backend.nhl import sog_hgb_count_model as hgb
    model, _, _ = hgb.load_model(hgb.MODEL_VERSIONS["V2"][1])
    eligible = frame.toi_avg_10.notna() & frame.shrunk_lambda_180.notna()
    frame = frame.copy()
    frame["run_production_expected_sog"] = frame.hgb_expected_sog.astype(float)
    if eligible.any():
        frame.loc[eligible, "hgb_expected_sog"] = model.predict(frame.loc[eligible, FEATURES].astype(float).to_numpy())
    return frame


def arms(contract_root: Path = CONTRACT_ROOT) -> list[Path]:
    return pcs.arms(contract_root)


def load_arm(arm_dir: Path):
    return pcs.load_arm(arm_dir)


def run_id_of(capture_dir: Path) -> str:
    return re.search(r"run_id=([^/]+)", str(capture_dir)).group(1)


def v2_inputs(run_dir: Path) -> pd.DataFrame:
    """The run's V2 feature rows, with the feature_ prefix removed."""
    f = pd.read_csv(Path(run_dir) / "sog_hgb_features.csv")
    f = f.rename(columns={f"feature_{c}": c for c in FEATURES})
    missing = sorted(set(FEATURES + KEYS + ["hgb_expected_sog", "formula_expected_sog"]) - set(f.columns))
    if missing:
        raise ValueError(f"SOG_CANDIDATE_V2_FEATURES_MISSING:{missing}")
    return f


def dailyfaceoff_observation(slate_date: str, now: pd.Timestamp | None = None,
                             root: Path | None = None) -> Path | None:
    """The latest Daily Faceoff capture of the slate taken at or before ``now`` (any time if None)."""
    caps = []
    for d in sorted(((root or DFO_ROOT) / f"season={pcs.season_of(slate_date)}" / f"slate_date={slate_date}").glob("observation=*")):
        stamp = pd.Timestamp(d.name.split("=", 1)[1][:15], tz="UTC")
        if (d / "lineups.csv").is_file() and (now is None or stamp <= now):
            caps.append(d)
    return caps[-1] if caps else None


def card_inputs(frame: pd.DataFrame, lineups: pd.DataFrame | None) -> pd.DataFrame:
    """Tonight's card per player from a projected lineup: PP1 (0/1), line or pair number, linemates' sog60_20.

    Teams without a projection stay missing; a projected team's player who is not on PP1 gets 0, and one
    not on a line or pair (scratch, extra) has no line number or linemates.
    """
    out = frame[KEYS + ["team_id"]].copy()
    out["pp1_start"] = np.nan
    out["unit_no_start"] = np.nan
    out["mate_sog60_start"] = np.nan
    if lineups is None or lineups.empty:
        return out[KEYS + CARD]
    lu = lineups[lineups.player_id.notna()].astype({"player_id": "int64"})
    teams = frame.groupby("team_id").player_id.apply(set)
    covered = {t for t, ids in teams.items() if set(lu.player_id) & ids}
    pp1 = set(lu.player_id[lu.unit.eq("PP1")])
    units = lu[lu.unit.isin(SKATER_UNITS)].drop_duplicates("player_id")
    unit_of = dict(zip(units.player_id, units.unit))
    rate = dict(zip(frame.player_id, frame.sog60_20))
    team_of = dict(zip(frame.player_id, frame.team_id))
    members: dict = {}
    for pid, u in unit_of.items():
        members.setdefault((team_of.get(pid), u), []).append(pid)
    in_team = out.team_id.isin(covered)
    out.loc[in_team, "pp1_start"] = out.player_id[in_team].isin(pp1).astype(float)
    u = out.player_id.map(unit_of)
    out["unit_no_start"] = pd.to_numeric(u.str[1:], errors="coerce").where(in_team)
    mates = []
    for pid, t, unit in zip(out.player_id, out.team_id, u):
        ids = [m for m in members.get((t, unit), []) if m != pid] if isinstance(unit, str) else []
        vals = [rate.get(m) for m in ids if rate.get(m) is not None and np.isfinite(rate.get(m))]
        mates.append(float(np.mean(vals)) if vals else np.nan)
    out["mate_sog60_start"] = np.where(in_team, mates, np.nan)
    return out[KEYS + CARD]


def capture_inputs(run_dir: Path, capture_dir: Path, slate_date: str, now: pd.Timestamp | None = None
                   ) -> tuple[pd.DataFrame, dict]:
    """V2 inputs of the run plus the PP unit and game lines from the same run's Points capture."""
    frame = v2_inputs(run_dir)
    slate = pd.read_csv(Path(capture_dir) / "source_input_00_canonical_slate.csv")
    games = slate[["game_id", "home_team_id", "away_team_id"]].drop_duplicates("game_id")
    frame = frame.merge(games, on="game_id", how="left", validate="many_to_one")
    if frame.home_team_id.isna().any():
        raise ValueError("SOG_CANDIDATE_GAME_NOT_IN_CAPTURE_SLATE")
    frame["team_id"] = np.where(frame.is_home.astype(float).eq(1), frame.home_team_id, frame.away_team_id).astype("int64")
    frame["game_date"] = slate_date
    logs = pd.read_csv(Path(capture_dir) / "source_input_02_official_skater_logs.csv")
    prior = pd.read_csv(pcs.PRIOR_SEASON_PP) if pcs.PRIOR_SEASON_PP.is_file() else None
    frame = frame.merge(pcs.pp_unit_inputs(frame, logs, prior), on=KEYS, how="left", validate="one_to_one")
    obs = pcs.morning_observation(slate_date, now)
    lines = pcs.game_line_inputs(games, obs)
    frame = frame.merge(lines, on=["game_id", "team_id"], how="left", validate="many_to_one")
    dfo = dailyfaceoff_observation(slate_date, now)
    lineups = pd.read_csv(dfo / "lineups.csv") if dfo else None
    frame = frame.merge(card_inputs(frame, lineups), on=KEYS, how="left", validate="one_to_one")
    if MEM_ROLE_HISTORY.is_file() and set(HISTORY_COLUMNS) <= set(logs.columns):
        frame = frame.merge(target_inputs(frame, pd.read_csv(MEM_ROLE_HISTORY), logs), on=KEYS, how="left", validate="one_to_one")
    meta = {"odds_observation": str(obs.relative_to(ROOT)) if obs else None,
            "dailyfaceoff_observation": str(dfo.relative_to(ROOT)) if dfo else None,
            "games_with_lines": int(lines.game_id.nunique()), "games": int(games.game_id.nunique()),
            "coverage": {c: float(frame[c].notna().mean()) for c in PPU + TOT + CARD}}
    return frame, meta


def score(frame: pd.DataFrame, model, columns: list[str]) -> pd.DataFrame:
    """Arm lambda where V2 is eligible (recent TOI and the shrunk lambda present), else production's."""
    eligible = frame.toi_avg_10.notna() & frame.shrunk_lambda_180.notna()
    lam = frame.hgb_expected_sog.astype(float).copy()
    if eligible.any():
        lam.loc[eligible] = model.predict(frame.loc[eligible, columns].astype(float).to_numpy())
    if not np.isfinite(lam).all() or lam.lt(0).any():
        raise ValueError("SOG_CANDIDATE_LAMBDA_INVALID")
    out = frame[KEYS + ["team_id"]].copy()
    out["eligible"] = eligible.to_numpy()
    out["production_expected_sog"] = frame.hgb_expected_sog.astype(float).to_numpy()
    out["expected_sog"] = lam.to_numpy()
    for line in LINES:
        out[f"p_over_{str(line).replace('.', '_')}"] = poisson.sf(int(line), out.expected_sog.to_numpy())
    return out


def output_dir(slate_date: str, run_id: str, arm: str, output_root: Path = OUTPUT_ROOT) -> Path:
    return (Path(output_root) / f"season={pcs.season_of(slate_date)}" / f"slate_date={slate_date}"
            / f"run_id={run_id}" / f"arm={arm}")


def score_run(capture_dir: Path, slate_date: str, *, runs_root: Path = RUNS_ROOT, output_root: Path | None = None,
              contract_root: Path = CONTRACT_ROOT, retrospective: bool = False) -> dict:
    """Score one daily run with every frozen arm; existing outputs are left as they are.

    ``retrospective`` scores every arm not retired into RETRO_OUTPUT_ROOT, with V2 rescored as the production column."""
    output_root = output_root or (RETRO_OUTPUT_ROOT if retrospective else OUTPUT_ROOT)
    capture_dir = Path(capture_dir)
    run_id = run_id_of(capture_dir)
    run_dir = Path(runs_root) / run_id
    if not (run_dir / "sog_hgb_features.csv").is_file():
        return {"status": "SKIPPED_NO_V2_FEATURES", "run_id": run_id}
    todo = [a for a in arms(contract_root)
            if runs_on(a.name.split("=", 1)[1], slate_date, retrospective)
            and not (output_dir(slate_date, run_id, a.name.split("=", 1)[1], output_root) / "summary.json").is_file()]
    if not todo:
        return {"status": "EXISTS", "run_id": run_id}
    stamp = pd.Timestamp(re.search(r"captured_at=(\d{8}T\d{6})", str(capture_dir)).group(1), tz="UTC")
    frame, meta = capture_inputs(run_dir, capture_dir, slate_date, now=stamp + pd.Timedelta(minutes=10))
    if retrospective:
        frame = rescore_v2(frame)
        e = frame.toi_avg_10.notna() & frame.shrunk_lambda_180.notna()
        meta = {**meta, "retrospective": True, "production_column": "V2 rescored on the run's features",
                "run_production_max_abs_diff": float((frame.hgb_expected_sog - frame.run_production_expected_sog)[e].abs().max() or 0.0)}
    scored = []
    lineup_arms = ("SOG_MR_LINEUP", "SOG_MR_LINEUP_OUT")
    if any(a.name.split("=", 1)[1] in lineup_arms for a in todo):
        try:
            li, lmeta = lineup.target_inputs(frame, slate_date)
            frame = frame.merge(li, on=KEYS, how="left", validate="one_to_one")
            meta = {**meta, "lineup": lmeta}
        except Exception as exc:   # never holds up the other arms
            meta = {**meta, "lineup": {"error": f"{type(exc).__name__}: {exc}"[:300]}}
    if any(a.name.endswith("=SOG_MR_LINEUP_OUT") for a in todo):
        try:
            oi, ometa = tout.live_inputs(frame, slate_date)
            frame = frame.merge(oi, on=KEYS, how="left", validate="one_to_one")
            meta = {**meta, "teammate_out": ometa}
        except Exception as exc:   # never holds up the other arms
            meta = {**meta, "teammate_out": {"error": f"{type(exc).__name__}: {exc}"[:300]}}
    for arm_dir in todo:
        name = arm_dir.name.split("=", 1)[1]
        contract, model = load_arm(arm_dir)
        missing = sorted(set(contract["feature_columns"]) - set(frame.columns))
        if missing:
            if name in ("SOG_MEM_ROLE", *lineup_arms):   # inputs unavailable: never holds up the other arms
                continue
            return {"status": "SKIPPED_INPUTS_MISSING", "missing": missing, "run_id": run_id}
        if set(CARD) & set(contract["feature_columns"]) and meta["dailyfaceoff_observation"] is None:
            continue   # no projected lineup before this run: the card arm waits for a run that has one
        preds = score(frame, model, contract["feature_columns"]).merge(frame[KEYS + PPU + TOT + CARD + (MEM_ROLE if name in ("SOG_MEM_ROLE", *lineup_arms) else [])
                                                         + (lineup.LINEUP if name in lineup_arms else [])
                                                         + (tout.OUT_INPUTS if name == "SOG_MR_LINEUP_OUT" else [])], on=KEYS, how="left")
        out = output_dir(slate_date, run_id, name, output_root)
        out.mkdir(parents=True, exist_ok=False)
        preds.to_csv(out / "predictions.csv", index=False, float_format="%.10g")
        if name in ("SOG_MEM_ROLE", *lineup_arms):
            meta = {**meta, "coverage": {**meta["coverage"], **{c: float(frame[c].notna().mean()) for c in MEM_ROLE}}}
        if name in lineup_arms:
            meta = {**meta, "coverage": {**meta["coverage"], **{c: float(frame[c].notna().mean()) for c in lineup.LINEUP}}}
        if name == "SOG_MR_LINEUP_OUT":
            meta = {**meta, "coverage": {**meta["coverage"], **{c: float(frame[c].notna().mean()) for c in tout.OUT_INPUTS}}}
        summary = {"schema_version": SCHEMA, "arm": name, "model_identity_sha256": contract["model_identity_sha256"],
                   "slate_date": slate_date, "run_id": run_id,
                   "v2_features": str((run_dir / "sog_hgb_features.csv").relative_to(ROOT)),
                   "points_capture": str(capture_dir.relative_to(ROOT)), "rows": int(len(preds)),
                   "eligible_rows": int(preds.eligible.sum()), **meta,
                   "contract_sha256": pcs.sha256(arm_dir / "contract.json"),
                   "scored_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                   "production_unchanged": True, "database_writes": 0}
        (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        scored.append(name)
    if not scored:
        return {"status": "WAITING_FOR_LINEUP", "run_id": run_id}
    return {"status": "SCORED", "arms": scored, "rows": int(len(frame)), "run_id": run_id}


def runs_for(slate_date: str) -> list[Path]:
    """The latest Points capture of each daily run for the slate."""
    latest: dict[str, Path] = {}
    for cap in pcs.captures_for(slate_date):
        latest[run_id_of(cap)] = cap
    return [latest[k] for k in sorted(latest)]
