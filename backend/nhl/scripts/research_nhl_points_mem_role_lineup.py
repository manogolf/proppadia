#!/usr/bin/env python3
"""Points: memory, role and lineup inputs (NHL Backlog P2.96; research only, read-only).

Production's goals + assists recipe and inputs (PROD) against the same plus MRL: SOG's memory and role
(`sog_memory_role.MEM_ROLE`), the shift-chart lineup inputs (`sog_lineup_inputs.LINEUP`), points per 60 decayed
(half-lives 10 / 30 / 80 games, strictly prior) and the previous game's two linemates' 30-game points per 60.
Rows and labels as the P2.57 rebuild (`rebuild_nhl_points_training_frames.py`), extended to 2026-27 (to
LAST_2026) by the same path with official outcomes from the reconciliation packages. Windows: fit 2023-24 +
2024-25, test 2025-10..12 and 2026-01..04; fit 2023-24..2025-26, test 2026-10..LAST_2026. Writes
``artifacts/analysis/nhl/points_mem_role_lineup_2026-12-02/predictions.pkl``.

    ./bin/python backend/nhl/scripts/research_nhl_points_mem_role_lineup.py
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import points_component_features as pcf  # noqa: E402
from backend.nhl.scripts import freeze_nhl_points_goals_assists as freeze  # noqa: E402
from backend.nhl.scripts import rebuild_nhl_points_training_frames as rebuild  # noqa: E402
from backend.nhl.scripts import research_nhl_points_goal_assist as ga  # noqa: E402
from backend.nhl.scripts import research_nhl_points_hgb_month_end_refit as mer  # noqa: E402
from backend.nhl.scripts import research_nhl_points_hgb_own_rate as own  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_lineup_inputs as lineup_research  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_pbp_inputs as pbp  # noqa: E402
from backend.nhl.scripts import run_nhl_points_hgb_pp_corrected_refit as refit  # noqa: E402
from backend.nhl.points_mem_role_lineup import MRL, PTS_MEM, linemate_points, points_memory  # noqa: E402
from backend.nhl.sog_lineup_inputs import LINEUP, linemates  # noqa: E402
from backend.nhl.sog_memory_role import MEM_ROLE  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/points_mem_role_lineup_2026-12-02"
KEYS = ["game_id", "player_id"]
LAST_2026 = pbp.LAST_2026_PBP
ARMS = {"PROD": list(freeze.FEATURES), "PROD_MRL": list(freeze.FEATURES) + MRL}
# P2.100: the same inputs with missing values left missing (the production recipe reads them as 0)
NA_ARMS = {"PROD_NA": ARMS["PROD"], "PROD_MRL_NA": ARMS["PROD_MRL"]}
DIAG = ["is_defense", "mean_toi_last10", "mean_pp_toi_last10", "own_games", "current_season_games_prior", "goals", "assists"]


def frames() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Points rows 2023-24..2026-27 with production inputs and labels (P2.57 rebuild path), plus the outcomes."""
    cache = OUT / "frames.pkl"
    if cache.is_file():
        return pd.read_pickle(cache)
    logs, _ = refit.pull_history()
    logs, _ = refit.apply_pp_zero_rule(logs)
    frozen = pd.read_csv(refit.FROZEN_FRAME, low_memory=False)
    frozen["game_id"] = frozen.game_id.astype("int64"); frozen["player_id"] = frozen.player_id.astype("int64")
    frozen = pd.concat([frozen, rebuild.utah_labels()], ignore_index=True)
    outcomes, _ = refit.official_outcomes(frozen)
    history, _ = refit.history_inputs(logs, outcomes)
    games = logs[["game_id", "game_date", "start_time_utc", "home_team_id", "away_team_id"]].drop_duplicates("game_id")
    # 2026-27 targets: official outcomes of players with ice time, through LAST_2026
    o26 = outcomes[outcomes.canonical_season.eq(2026)]
    played = logs[logs.canonical_season.eq(2026) & logs.toi_minutes.gt(0)][KEYS + ["is_home", "game_date"]]
    t26 = o26[KEYS + ["goals", "assists"]].merge(played, on=KEYS)
    t26 = t26[pd.to_datetime(t26.game_date) <= pd.Timestamp(LAST_2026)]
    t26 = t26.assign(canonical_season=2026, realized_points=(t26.goals + t26.assists).astype(int))
    frozen = frozen.loc[frozen.game_id.isin(games.game_id)].reset_index(drop=True)
    targets = pd.concat([frozen[KEYS + ["canonical_season", "is_home", "realized_points"]],
                         t26[KEYS + ["canonical_season", "is_home", "realized_points"]]], ignore_index=True)
    rebuilt = refit.build_targets(history, games, targets[KEYS + ["canonical_season", "is_home"]])
    rebuilt = rebuilt.merge(targets[KEYS + ["canonical_season", "realized_points"]], on=KEYS, validate="one_to_one")
    rebuilt = rebuilt.merge(mer.extra_features(history, rebuilt[KEYS + ["game_date", "canonical_season"]]), on=KEYS, validate="one_to_one")
    rebuilt = rebuilt.drop(columns=["is_defense"], errors="ignore").merge(mer.positions(), on="player_id", how="left")
    rebuilt["is_defense"] = rebuilt.is_defense.fillna(0).astype(int)
    o = outcomes.rename(columns={"canonical_season": "season"})
    o["game_id"] = o.game_id.astype("int64"); o["player_id"] = o.player_id.astype("int64")
    api = pd.read_csv(own.SEASON_2022)
    prior = pd.concat([pcf.season_totals(o[o.season.isin([2023, 2024, 2025])]),
                       pd.DataFrame({"player_id": api.player_id, "season": 2022, "games": api.games, "points": api.points,
                                     "goals": api.goals, "assists": api.assists})], ignore_index=True)[pcf.TOTAL_COLUMNS]
    hist = pcf.add_features(rebuilt.rename(columns={"canonical_season": "season"}), o, prior, pcf.league_rates(prior))
    hist = hist.merge(o[KEYS + ["goals", "assists"]], on=KEYS, how="left", validate="one_to_one")
    if hist.goals.isna().any() or (hist.goals + hist.assists != hist.realized_points).any():
        raise SystemExit("POINTS_COMPONENT_LABELS_INCONSISTENT")
    cols = ["slate_date", *KEYS, "season", *freeze.FEATURES, "goals", "assists", "realized_points"]
    toi = logs[logs.toi_minutes.gt(0)][KEYS + ["game_date", "toi_minutes"]]
    pm = o[KEYS + ["goals", "assists"]].merge(toi, on=KEYS)
    out = (hist[cols].reset_index(drop=True), pm)
    OUT.mkdir(parents=True, exist_ok=True)
    pd.to_pickle(out, cache)
    return out


def mrl_inputs(pm: pd.DataFrame) -> pd.DataFrame:
    """MRL for every played player-game in ``pm`` (also the Points candidate freeze's training inputs)."""
    mem = points_memory(pm)
    _, _, shifts = pbp.load()
    out = mem[KEYS + PTS_MEM].merge(linemate_points(mem, linemates(shifts)), on=KEYS, how="left")
    sog = lineup_research.frame()[KEYS + MEM_ROLE + LINEUP].drop_duplicates(KEYS)
    return out.merge(sog, on=KEYS, how="left")


def x_na(frame: pd.DataFrame, features: list[str]) -> np.ndarray:
    """``x_matrix`` without the fill-zero step (attempts imputation kept)."""
    from backend.nhl.scripts import score_nhl_points_hgb_shadow as scorer
    x = frame[features].apply(pd.to_numeric, errors="coerce").replace([np.inf, -np.inf], np.nan)
    x["attempts_d10_per60"] = scorer.impute_unknown_attempts(x)
    return x.astype(float).to_numpy()


def fit_na(train: pd.DataFrame, features: list[str], target: str) -> dict:
    from sklearn.ensemble import HistGradientBoostingRegressor
    from sklearn.preprocessing import StandardScaler
    x = x_na(train, features)
    scaler = StandardScaler().fit(x)
    model = HistGradientBoostingRegressor(**mer.HGB_KW).fit(scaler.transform(x), train[target].to_numpy(float))
    return {"features": features, "scaler": scaler, "model": model}


def predict_na(m: dict, frame: pd.DataFrame) -> np.ndarray:
    return np.maximum(m["model"].predict(m["scaler"].transform(x_na(frame, m["features"]))), 1e-8)


def main() -> int:
    f, pm = frames()
    print("rows by season", f.season.value_counts().sort_index().to_dict(), flush=True)
    f = f.merge(mrl_inputs(pm), on=KEYS, how="left")
    f = f.merge(mer.positions(), on="player_id", how="left")   # position for P2.99 segments (not a model input)
    f["is_defense"] = f.is_defense.fillna(0).astype(int)
    f["date"] = pd.to_datetime(f.slate_date).dt.strftime("%Y-%m-%d")
    out = []
    for window, train, test in (
            ("2025-10..12", f.season.isin([2023, 2024]), f.season.eq(2025) & f.date.lt("2026-01-01")),
            ("2026-01..04", f.season.isin([2023, 2024]), f.season.eq(2025) & f.date.ge("2026-01-01")),
            ("2026-10..", f.season.isin([2023, 2024, 2025]), f.season.eq(2026))):
        a, b = f[train], f[test].copy()
        for arm, cols in ARMS.items():
            g = ga.fit_count(a, cols, "goals"); s = ga.fit_count(a, cols, "assists")
            b[f"{arm}_g"], b[f"{arm}_a"] = ga.predict_count(g, b), ga.predict_count(s, b)
            b[arm] = b[f"{arm}_g"] + b[f"{arm}_a"]
        for arm, cols in NA_ARMS.items():
            g = fit_na(a, cols, "goals"); s = fit_na(a, cols, "assists")
            b[f"{arm}_g"], b[f"{arm}_a"] = predict_na(g, b), predict_na(s, b)
            b[arm] = b[f"{arm}_g"] + b[f"{arm}_a"]
        out.append(b.assign(window=window))
        print(window, "train", len(a), "test", len(b), "coverage", {c: round(float(b[c].notna().mean()), 2) for c in
                                                                   ("toi_hl30", "lm_sog60", "pts60_hl30", "lm_pts60")}, flush=True)
    arms = [*ARMS, *NA_ARMS]
    cols = ["window", "date", "game_id", "player_id", "realized_points", *arms, *[f"{a}_{c}" for a in arms for c in "ga"], *MRL, *DIAG]
    pd.concat(out)[cols].loc[:, lambda d: ~d.columns.duplicated()].to_pickle(OUT / "predictions_p2_99_p2_100.pkl")   # P2.96's file kept
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
