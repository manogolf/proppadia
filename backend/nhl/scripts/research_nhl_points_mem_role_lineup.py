#!/usr/bin/env python3
"""Points: memory, role and lineup inputs (NHL Backlog P2.96; research only, read-only).

Production's goals + assists recipe and inputs (PROD) against the same plus MRL: SOG's memory and role
(`sog_memory_role.MEM_ROLE`), the shift-chart lineup inputs (`sog_lineup_inputs.LINEUP`), points per 60 decayed
(half-lives 10 / 30 / 80 games, strictly prior) and the previous game's two linemates' 30-game points per 60.
Rows and labels as the P2.57 rebuild (`rebuild_nhl_points_training_frames.py`), extended to 2026-27 (to
LAST_2026) by the same path with official outcomes from the reconciliation packages. Windows: fit 2023-24 +
2024-25, test 2025-10..12 and 2026-01..04; fit 2023-24..2025-26, test 2026-10..LAST_2026. Writes
``artifacts/analysis/nhl/points_mem_role_lineup_2026-12-02/predictions.pkl``.

    ./bin/python backend/nhl/scripts/research_nhl_points_mem_role_lineup.py            # P2.96 / P2.99 / P2.100
    ./bin/python backend/nhl/scripts/research_nhl_points_mem_role_lineup.py --level    # P2.101 scoring level
    ./bin/python backend/nhl/scripts/research_nhl_points_mem_role_lineup.py --drift    # P2.102 input drift, relative shots
    ./bin/python backend/nhl/scripts/research_nhl_points_mem_role_lineup.py --conversion   # P2.104 conversion-aware inputs
    ./bin/python backend/nhl/scripts/research_nhl_points_mem_role_lineup.py --long         # P2.106 training from 2017-18
    ./bin/python backend/nhl/scripts/research_nhl_points_mem_role_lineup.py --tune         # P2.107 tuning the long fit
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
# P2.101: scoring level. LVL inputs from the 400 league games before the slate; RECENT weights 0.5 per season back.
LVL = ["lg_goals_pg", "lg_assists_pg"]
LVL_GAMES, SEASON_DECAY = 400, 0.5
LEVEL_ARMS = {"PROD_MRL": (ARMS["PROD_MRL"], False), "LVL": (ARMS["PROD_MRL"] + LVL, False),
              "RECENT": (ARMS["PROD_MRL"], True), "LVL_RECENT": (ARMS["PROD_MRL"] + LVL, True)}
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


# P2.105 / P2.106: older seasons from the raw backfill (research files, no database rows)
PRE_SEASONS = [2016, 2017, 2018, 2019, 2020, 2021, 2022]
PRE_LOGS = ROOT / "artifacts/analysis/nhl/points_pre2023_backfill_2026-12-02/logs"
SEASON_2015 = own.SEASON_2022.parent / "skater_totals_season=20152016.csv"


def _tag(seasons: list[int]) -> str:
    """Cache-name suffix: empty for the P2.106 seasons, so those caches are unchanged."""
    return "" if list(seasons) == PRE_SEASONS else "_" + "_".join(map(str, seasons))


def pre2023_logs(seasons: list[int] = PRE_SEASONS) -> pd.DataFrame:
    """Built logs 2016-17..2022-23 in ``refit.pull_history``'s shape (team IDs canonical; no stored start time)."""
    L = pd.concat([pd.read_pickle(PRE_LOGS / f"season={s}.pkl") for s in seasons], ignore_index=True)
    side = L.groupby("game_id").apply(lambda g: pd.Series({"home_team_id": g.loc[g.is_home, "team_id"].iloc[0],
                                                           "away_team_id": g.loc[~g.is_home, "team_id"].iloc[0]}),
                                      include_groups=False).reset_index()
    L = L.merge(side, on="game_id").rename(columns={"season": "canonical_season"})
    L["start_time_utc"] = pd.to_datetime(L.game_date).dt.tz_localize("UTC") + pd.Timedelta(hours=23)   # as 2023-24
    L["pp_sog"], L["created_at"] = np.nan, pd.NaT
    L["raw_team_id"] = L.team_id
    for c in KEYS:
        L[c] = L[c].astype("int64")
    return L


def frames_pre2023(seasons: list[int] = PRE_SEASONS) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Points rows 2016-17..2022-23 through the same path as ``frames()`` (history from these seasons only, so the
    2023-24+ rows of ``frames()`` are unchanged). Labels: boxscore goals and assists (P2.105 parity 99.97% / 99.82%)."""
    cache = OUT / f"frames_pre2023{_tag(seasons)}.pkl"
    if cache.is_file():
        return pd.read_pickle(cache)
    logs, _ = refit.apply_pp_zero_rule(pre2023_logs(seasons))
    outcomes = logs[KEYS + ["game_date", "canonical_season", "goals", "assists"]].copy()
    history, _ = refit.history_inputs(logs, outcomes)
    games = logs[["game_id", "game_date", "start_time_utc", "home_team_id", "away_team_id"]].drop_duplicates("game_id")
    played = logs[logs.toi_minutes.gt(0)].assign(realized_points=lambda d: (d.goals + d.assists).astype(int))
    # build_features' component step reads the production contract's prior/league tables (2022 onward); the four
    # component inputs are recomputed below by pcf.add_features with these seasons' own tables (it overwrites them)
    from backend.nhl.scripts import export_nhl_points_hgb_features as exp
    original = exp.add_component_features
    exp.add_component_features = lambda result, history, slate: result.assign(**{c: np.nan for c in pcf.FEATURES})
    try:
        rebuilt = refit.build_targets(history, games, played[KEYS + ["canonical_season", "is_home"]])
    finally:
        exp.add_component_features = original
    rebuilt = rebuilt.merge(played[KEYS + ["canonical_season", "realized_points"]], on=KEYS, validate="one_to_one")
    rebuilt = rebuilt.merge(mer.extra_features(history, rebuilt[KEYS + ["game_date", "canonical_season"]]), on=KEYS,
                            validate="one_to_one")
    pos = mer.positions()
    box = logs.drop_duplicates("player_id").assign(is_defense=lambda d: d.position.eq("D").astype(int))[["player_id", "is_defense"]]
    pos = pd.concat([pos, box[~box.player_id.isin(pos.player_id)]], ignore_index=True)
    rebuilt = rebuilt.drop(columns=["is_defense"], errors="ignore").merge(pos, on="player_id", how="left")
    rebuilt["is_defense"] = rebuilt.is_defense.fillna(0).astype(int)
    o = outcomes.rename(columns={"canonical_season": "season"})
    first = min(seasons) - 1   # official API totals of the season before the first built one (prior-season inputs)
    api = pd.read_csv(SEASON_2015.with_name(f"skater_totals_season={first}{first + 1}.csv"))
    prior = pd.concat([pcf.season_totals(o), pd.DataFrame({"player_id": api.player_id, "season": first, "games": api.games,
                       "points": api.points, "goals": api.goals, "assists": api.assists})], ignore_index=True)[pcf.TOTAL_COLUMNS]
    hist = pcf.add_features(rebuilt.rename(columns={"canonical_season": "season"}), o, prior, pcf.league_rates(prior))
    hist = hist.merge(o[KEYS + ["goals", "assists"]], on=KEYS, how="left", validate="one_to_one")
    cols = ["slate_date", *KEYS, "season", *freeze.FEATURES, "goals", "assists", "realized_points"]
    pm = logs[logs.toi_minutes.gt(0)][KEYS + ["goals", "assists", "game_date", "toi_minutes"]]
    out = (hist[cols].reset_index(drop=True), pm)
    pd.to_pickle(out, cache)
    return out


def pre2023_events(seasons: list[int] = PRE_SEASONS) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Attempts, faceoffs and shifts 2016-17..2022-23 from the raw backfill, parsed as ``research_nhl_sog_pbp_inputs.load``."""
    import gzip
    import json
    from backend.nhl.scripts import research_nhl_points_onice_xg as ox
    cache = OUT / f"events_pre2023{_tag(seasons)}.pkl"
    if cache.is_file():
        return pd.read_pickle(cache)
    raw = PRE_LOGS.parent / "raw"
    att, fo, shifts = [], [], []
    for season in seasons:
        for d in sorted((raw / f"season={season}").glob("game=*")):
            a, f = pbp.parse(json.load(gzip.open(d / "pbp.json.gz", "rt")))
            att.extend(a); fo.extend(f)
            shifts.append(ox.shifts_from_json(json.load(gzip.open(d / "shifts.json.gz", "rt"))))
    out = (pd.DataFrame(att).drop_duplicates(["game_id", "t", "team", "shooter", "kind"]), pd.DataFrame(fo).drop_duplicates(),
           pd.concat(shifts).drop_duplicates())
    pd.to_pickle(out, cache)
    return out


def mrl_inputs_pre2023(pm: pd.DataFrame, seasons: list[int] = PRE_SEASONS) -> pd.DataFrame:
    """MRL for 2016-17..2022-23: the SOG research frame built from the backfill logs and events (the same code as
    ``mrl_inputs``, with ``research.pull`` and ``pbp.load`` pointed at the older seasons for this call only)."""
    from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research
    cache = OUT / f"mrl_pre2023{_tag(seasons)}.pkl"
    if cache.is_file():
        return pd.read_pickle(cache)
    L = pre2023_logs(seasons)
    logs = L.rename(columns={"canonical_season": "season"}).assign(game_type="02", game_date=lambda d: pd.to_datetime(d.game_date))
    logs = logs[["player_id", "game_id", "game_date", "season", "game_type", "is_home", "home_team_id", "away_team_id",
                 "shots_on_goal", "toi_minutes", "pp_toi_minutes", "shot_attempts"]]
    pos = L.drop_duplicates("player_id").assign(group=lambda d: np.where(d.position.eq("D"), "D", "F"))[["player_id", "group"]]
    events = pre2023_events(seasons)
    pull, load = research.pull, pbp.load
    research.pull, pbp.load = (lambda: (logs, pos)), (lambda: events)
    try:
        sog = lineup_research.frame()[KEYS + MEM_ROLE + LINEUP].drop_duplicates(KEYS)
    finally:
        research.pull, pbp.load = pull, load
    mem = points_memory(pm)
    out = mem[KEYS + PTS_MEM].merge(linemate_points(mem, linemates(events[2])), on=KEYS, how="left")
    out = out.merge(sog, on=KEYS, how="left")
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


def league_level(pm: pd.DataFrame, dates: pd.Series) -> pd.DataFrame:
    """League goals and assists per skater-game over the LVL_GAMES games strictly before each date
    (the per-game definition of ``points_component_features.league_rates``)."""
    g = pm.assign(n=1).groupby("game_id").agg(game_date=("game_date", "first"), goals=("goals", "sum"),
                                                assists=("assists", "sum"), n=("n", "sum"))
    g = g.assign(game_date=pd.to_datetime(g.game_date)).sort_values(["game_date"]).reset_index()
    cs = g[["goals", "assists", "n"]].cumsum().to_numpy()
    cs = np.vstack([np.zeros(3), cs])
    d = pd.to_datetime(pd.Series(sorted(dates.unique())))
    hi = np.searchsorted(g.game_date.to_numpy(), d.to_numpy(), side="left")
    lo = np.maximum(hi - LVL_GAMES, 0)
    t = cs[hi] - cs[lo]
    with np.errstate(all="ignore"):
        return pd.DataFrame({"date": d.dt.strftime("%Y-%m-%d"), "lg_goals_pg": t[:, 0] / t[:, 2], "lg_assists_pg": t[:, 1] / t[:, 2]})


def fit_weighted(train: pd.DataFrame, features: list[str], target: str, weight: np.ndarray | None) -> dict:
    from sklearn.ensemble import HistGradientBoostingRegressor
    from sklearn.preprocessing import StandardScaler
    x = mer.x_matrix(train, features)
    scaler = StandardScaler().fit(x)
    model = HistGradientBoostingRegressor(**mer.HGB_KW).fit(scaler.transform(x), train[target].to_numpy(float), sample_weight=weight)
    return {"feature_columns": features, "scaler": scaler, "model": model}


def main_level(f: pd.DataFrame, pm: pd.DataFrame) -> int:
    """P2.101: PROD_MRL against LVL, RECENT and LVL_RECENT."""
    s = pm.assign(season=np.where(pd.to_datetime(pm.game_date).dt.month >= 9, pd.to_datetime(pm.game_date).dt.year,
                                  pd.to_datetime(pm.game_date).dt.year - 1))
    s = s[s.game_id.astype(str).str[4:6].eq("02")]
    lv = s.groupby("season").agg(goals=("goals", "mean"), assists=("assists", "mean"), n=("goals", "size"))
    print("league per skater-game by season (rows with ice time):\n", lv.round(4).to_string(), flush=True)
    f = f.merge(league_level(s, f.date), on="date", how="left")
    out = []
    for window, train, test in WINDOWS(f):
        a, b = f[train], f[test].copy()
        w = SEASON_DECAY ** (a.season.max() - a.season).to_numpy(float)
        for arm, (cols, recent) in LEVEL_ARMS.items():
            m = {t: fit_weighted(a, cols, t, w if recent else None) for t in ("goals", "assists")}
            b[f"{arm}_g"], b[f"{arm}_a"] = ga.predict_count(m["goals"], b), ga.predict_count(m["assists"], b)
            b[arm] = b[f"{arm}_g"] + b[f"{arm}_a"]
        out.append(b.assign(window=window))
        print(window, "train", len(a), "test", len(b), "LVL coverage", round(float(b.lg_goals_pg.notna().mean()), 3),
              "test lg_assists_pg", round(float(b.lg_assists_pg.mean()), 4), "train", round(float(a.lg_assists_pg.mean()), 4), flush=True)
    cols = ["window", "date", "game_id", "player_id", "realized_points", "goals", "assists", *LEVEL_ARMS,
            *[f"{x}_{c}" for x in LEVEL_ARMS for c in "ga"], *LVL]
    pd.concat(out)[cols].to_pickle(OUT / "predictions_p2_101.pkl")
    return 0


# P2.102: input groups for the drift attribution; shot inputs made relative for PROD_MRL_REL
SHOT_REL = ["d10_sog_per60", "attempts_d10_per60", "team_d10_sf_per_game", "sog60_hl10", "sog60_hl30", "sog60_hl80", "lm_sog60"]


def drift_groups(cols: list[str]) -> dict[str, list[str]]:
    shot = SHOT_REL + ["att_share"]
    toi = [c for c in cols if c.startswith(("toi_", "pp_")) or c in ("mean_toi_last10", "mean_pp_toi_last10")]
    pts = [c for c in cols if c.startswith(("current_season_", "own_", "pts60_")) or c in
           ("player_points_last10", "goal_rate", "assist_rate", "lm_pts60")]
    g = {"shot volume": [c for c in cols if c in shot], "ice time": toi, "points history": pts}
    g["rest"] = [c for c in cols if not any(c in v for v in g.values())]
    return g


def quantile_map(test: pd.DataFrame, train: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    """Test values moved onto the training distribution (same percentile), forwards and defence apart; NaN kept."""
    out = test.copy()
    for d in (0, 1):
        ti, ri = test.is_defense.eq(d), train.is_defense.eq(d)
        for c in cols:
            ref = pd.to_numeric(train.loc[ri, c], errors="coerce").dropna().to_numpy()
            v = pd.to_numeric(test.loc[ti, c], errors="coerce")
            if len(ref) == 0 or v.notna().sum() == 0:
                continue
            out.loc[ti & v.notna(), c] = np.quantile(ref, v.rank(pct=True).dropna().to_numpy())
    return out


def main_drift(f: pd.DataFrame) -> int:
    """P2.102: (A) shortfall attribution by input group; (B) PROD_MRL_REL."""
    from backend.nhl.scripts import research_nhl_points_minutes_scaling as ms
    from backend.nhl.scripts import research_nhl_points_per_minute_corrected as pmc
    from backend.nhl.scripts import score_nhl_points_hgb_shadow as scorer
    f = f.copy()
    f["attempts_d10_per60"] = scorer.impute_unknown_attempts(f)
    season = pmc.season_of(pd.to_datetime(f.slate_date))
    means = {(s_, c): float(pd.to_numeric(f[c], errors="coerce")[season == s_].mean()) for s_ in set(season) for c in SHOT_REL}
    fallback = {(s_ + 1, c): v for (s_, c), v in means.items()}
    for c in SHOT_REL:
        fallback.setdefault((2023, c), means[(2023, c)])
    f = ms.add_relative(f, fallback, columns=tuple(SHOT_REL))
    rel = f.assign(**{c: f[f"{c}_rel"] for c in SHOT_REL})
    out, rows = [], []
    for window, train, test in WINDOWS(f):
        a, b = f[train], f[test].copy()
        cols_all = ARMS["PROD_MRL"]
        print(f"\n== {window}: input means, training vs test ==", flush=True)
        for c in cols_all:
            x, y = pd.to_numeric(a[c], errors="coerce"), pd.to_numeric(b[c], errors="coerce")
            print(f"  {c:28s} {x.mean():9.4f} {y.mean():9.4f} {100 * (y.mean() / x.mean() - 1) if x.mean() else np.nan:+7.1f}%", flush=True)
        for arm, cols in (("PROD", ARMS["PROD"]), ("PROD_MRL", cols_all)):
            m = {t: ga.fit_count(a, cols, t) for t in ("goals", "assists")}
            base_g, base_a = ga.predict_count(m["goals"], b), ga.predict_count(m["assists"], b)
            b[f"{arm}_g"], b[f"{arm}_a"] = base_g, base_a
            b[arm] = base_g + base_a
            rows.append((window, arm, "none", b.goals.mean() - base_g.mean(), b.assists.mean() - base_a.mean()))
            for grp, gc in {**drift_groups(cols), "all inputs": cols}.items():
                q = quantile_map(b, a, gc)
                rows.append((window, arm, grp, b.goals.mean() - ga.predict_count(m["goals"], q).mean(),
                             b.assists.mean() - ga.predict_count(m["assists"], q).mean()))
        ra, rb = rel[train], rel[test]
        m = {t: ga.fit_count(ra, cols_all, t) for t in ("goals", "assists")}
        b["PROD_MRL_REL_g"], b["PROD_MRL_REL_a"] = ga.predict_count(m["goals"], rb), ga.predict_count(m["assists"], rb)
        b["PROD_MRL_REL"] = b.PROD_MRL_REL_g + b.PROD_MRL_REL_a
        out.append(b.assign(window=window))
        print(window, "train", len(a), "test", len(b), flush=True)
    r = pd.DataFrame(rows, columns=["window", "arm", "mapped", "goals_short", "assists_short"])
    print("\n== shortfall per row (actual minus expected) after mapping each group onto training ==")
    print(r.round(4).to_string(index=False))
    r.to_csv(OUT / "p2_102_attribution.csv", index=False)
    arms = ["PROD", "PROD_MRL", "PROD_MRL_REL"]
    cols = ["window", "date", "game_id", "player_id", "realized_points", "goals", "assists", *arms, *[f"{x}_{c}" for x in arms for c in "ga"]]
    pd.concat(out)[cols].to_pickle(OUT / "predictions_p2_102.pkl")
    return 0


# P2.104: conversion-aware inputs
CONV = ["lg_pts_per_sog", "lg_sh_pct", "lg_ast_per_goal"]
XPTS_COLS = ["d10_sog_per60", "sog60_hl10", "sog60_hl30", "sog60_hl80", "lm_sog60", "team_d10_sf_per_game"]


def league_conversion(dates: pd.Series) -> pd.DataFrame:
    """League points per SOG, shooting % and assists per goal, season to date strictly before each date (after 7 slates),
    else the previous season's full value (the first season uses its own), as P2.46 ``add_relative``."""
    from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research
    logs, _ = research.pull()
    lg = logs[logs.game_type.eq("02") & logs.toi_minutes.gt(0)][KEYS + ["season", "game_date", "shots_on_goal"]].copy()
    lg[KEYS] = lg[KEYS].astype("int64")
    f, pm = frames()
    o = pm[KEYS + ["goals", "assists"]].astype({"game_id": "int64", "player_id": "int64"})
    L = lg.merge(o, on=KEYS)
    L["day"] = pd.to_datetime(L.game_date).dt.normalize()
    d = L.groupby(["season", "day"])[["goals", "assists", "shots_on_goal"]].sum().reset_index().sort_values(["season", "day"])
    full = d.groupby("season")[["goals", "assists", "shots_on_goal"]].sum()
    rows = []
    for day in pd.to_datetime(pd.Series(sorted(dates.unique()))):
        season = day.year if day.month >= 9 else day.year - 1
        cur = d[d.season.eq(season) & d.day.lt(day)]
        if len(cur) >= 7:
            G, A, S = cur.goals.sum(), cur.assists.sum(), cur.shots_on_goal.sum()
        else:
            G, A, S = full.loc[season - 1] if season - 1 in full.index else full.loc[season]
        rows.append((day.strftime("%Y-%m-%d"), (G + A) / S, 100 * G / S, A / G))
    out = pd.DataFrame(rows, columns=["date", *CONV])
    return out[["date", *CONV]]


def main_conv(f: pd.DataFrame) -> int:
    """P2.104: XPTS, XPTS_LG and GLM_CONV against PROD_MRL."""
    f = f.merge(league_conversion(f.date), on="date", how="left")
    print("league conversion inputs by season-month (mean):")
    print(f.assign(m=f.date.str[:7]).groupby("m")[CONV].mean().round(4).to_string(), flush=True)
    x = f.copy()
    for c in XPTS_COLS:
        x[c] = pd.to_numeric(x[c], errors="coerce") * x.lg_pts_per_sog
    f["log_lg_pts_per_sog"] = np.log(f.lg_pts_per_sog)
    base_cols = ARMS["PROD_MRL"]
    out = []
    windows = (("2024-25 fwd", f.season.eq(2023), f.season.eq(2024)), *WINDOWS(f))
    for window, train, test in windows:
        b = f[test].copy()
        for arm, frame, cols in (("PROD_MRL", f, base_cols), ("XPTS", x, base_cols), ("XPTS_LG", x, base_cols + CONV)):
            a, t = frame[train], frame[test]
            m = {k: ga.fit_count(a, cols, k) for k in ("goals", "assists")}
            b[f"{arm}_g"], b[f"{arm}_a"] = ga.predict_count(m["goals"], t), ga.predict_count(m["assists"], t)
            b[arm] = b[f"{arm}_g"] + b[f"{arm}_a"]
        glm = mer.fit_offset(f[train], base_cols + ["log_lg_pts_per_sog"])
        b["GLM_CONV"] = mer.predict_offset(glm, b)
        out.append(b.assign(window=window))
        coef = glm["glm"].coef_[-1] / glm["scaler"].scale_[-1]
        print(window, "train", int(train.sum()), "test", len(b), "GLM coefficient on log lg_pts_per_sog", round(float(coef), 3),
              "| lg_pts_per_sog train", round(float(f[train].lg_pts_per_sog.mean()), 4), "test", round(float(b.lg_pts_per_sog.mean()), 4), flush=True)
    arms = ["PROD_MRL", "XPTS", "XPTS_LG", "GLM_CONV"]
    cols = ["window", "date", "game_id", "player_id", "realized_points", "goals", "assists", *arms,
            *[f"{a}_{c}" for a in arms[:3] for c in "ga"], *CONV]
    pd.concat(out)[cols].to_pickle(OUT / "predictions_p2_104.pkl")
    return 0


def main_long(f: pd.DataFrame) -> int:
    """P2.106: BASE (current training seasons) against LONG (from 2017-18) and LONG_NOCOVID, PROD_MRL recipe."""
    old, pm_old = frames_pre2023()
    old = old.merge(mrl_inputs_pre2023(pm_old), on=KEYS, how="left")
    old["date"] = pd.to_datetime(old.slate_date).dt.strftime("%Y-%m-%d")
    f = pd.concat([old, f[old.columns.intersection(f.columns)]], ignore_index=True)
    print("rows by season", f.season.value_counts().sort_index().to_dict(), flush=True)
    cols = ARMS["PROD_MRL"]
    covid = f.season.isin([2019, 2020])
    windows = (("2024-25 fwd", 2023, f.season.eq(2024)),
               ("2025-10..12", 2024, f.season.eq(2025) & f.date.lt("2026-01-01")),
               ("2026-01..04", 2024, f.season.eq(2025) & f.date.ge("2026-01-01")),
               ("2026-10..", 2025, f.season.eq(2026)))
    out = []
    for window, last, test in windows:
        b = f[test].copy()
        trains = {"BASE": f.season.between(2023, last), "LONG": f.season.between(2017, last),
                  "LONG_NOCOVID": f.season.between(2017, last) & ~covid}
        for arm, tr in trains.items():
            a = f[tr]
            m = {k: ga.fit_count(a, cols, k) for k in ("goals", "assists")}
            b[f"{arm}_g"], b[f"{arm}_a"] = ga.predict_count(m["goals"], b), ga.predict_count(m["assists"], b)
            b[arm] = b[f"{arm}_g"] + b[f"{arm}_a"]
            print(window, arm, "train rows", int(tr.sum()), "seasons", sorted(f[tr].season.unique().tolist()), flush=True)
            if window == "2026-10.." and arm == "LONG":
                lam = lambda x: ga.predict_count(m["goals"], x) + ga.predict_count(m["assists"], x)  # noqa: E731
                y = b.realized_points.to_numpy(float)
                ll = lambda p: float(np.mean(p - y * np.log(np.clip(p, 1e-9, None))))  # noqa: E731
                base_ll, rng, drops = ll(lam(b)), np.random.default_rng(0), {}
                for c in cols:
                    x = b.copy(); x[c] = rng.permutation(x[c].to_numpy())
                    drops[c] = 1000 * (ll(lam(x)) - base_ll)
                print("LONG permutation drop x1000 (2026-10..), top 12:",
                      {k: round(v, 2) for k, v in sorted(drops.items(), key=lambda kv: -kv[1])[:12]}, flush=True)
        out.append(b.assign(window=window))
    arms = list(trains)
    keep = ["window", "date", "game_id", "player_id", "realized_points", "goals", "assists", *arms, *[f"{a}_{c}" for a in arms for c in "ga"]]
    pd.concat(out)[keep].to_pickle(OUT / "predictions_p2_106.pkl")
    return 0


# P2.107: settings fixed in advance (learning rate 0.05, l2 1.0; leaves x minimum rows per leaf), rounds up to 1,000
TUNE_GRID = [{"max_leaf_nodes": l, "min_samples_leaf": m} for l in (15, 31) for m in (20, 200)]
TUNE_KW = {"loss": "poisson", "learning_rate": 0.05, "l2_regularization": 1.0, "early_stopping": False, "random_state": 42}
MAX_ROUNDS = 1000


def fit_kw(train: pd.DataFrame, cols: list[str], target: str, kw: dict) -> dict:
    from sklearn.ensemble import HistGradientBoostingRegressor
    from sklearn.preprocessing import StandardScaler
    x = mer.x_matrix(train, cols)
    scaler = StandardScaler().fit(x)
    model = HistGradientBoostingRegressor(**kw).fit(scaler.transform(x), train[target].to_numpy(float))
    return {"feature_columns": cols, "scaler": scaler, "model": model}


def select(train: pd.DataFrame, hold: pd.DataFrame, cols: list[str], target: str) -> tuple[dict, list]:
    """Best setting and round count by Poisson deviance on the held-out last training season (training data only)."""
    y = hold[target].to_numpy(float)
    dev = lambda p: float(np.mean(p - y * np.log(np.clip(p, 1e-9, None))))  # noqa: E731
    xh = None
    table = []
    ref = fit_kw(train, cols, target, {**mer.HGB_KW})
    table.append(("production (0.1, 15 leaves, 100)", 100, 1000 * dev(ga.predict_count(ref, hold))))
    best = None
    for g in TUNE_GRID:
        m = fit_kw(train, cols, target, {**TUNE_KW, **g, "max_iter": MAX_ROUNDS})
        if xh is None:
            xh = m["scaler"].transform(mer.x_matrix(hold, cols))
        xs = m["scaler"].transform(mer.x_matrix(hold, cols))
        curve = [dev(np.maximum(p, 1e-8)) for p in m["model"].staged_predict(xs)]
        i = int(np.argmin(curve))
        table.append((f"0.05, {g['max_leaf_nodes']} leaves, min {g['min_samples_leaf']}", i + 1, 1000 * curve[i]))
        if best is None or curve[i] < best[1]:
            best = ({**TUNE_KW, **g, "max_iter": i + 1}, curve[i])
    return best[0], table


def main_tune(f: pd.DataFrame) -> int:
    """P2.107: TUNED against LONG_NOCOVID (production settings) and BASE, P2.106 rows and windows."""
    old, pm_old = frames_pre2023()
    old = old.merge(mrl_inputs_pre2023(pm_old), on=KEYS, how="left")
    old["date"] = pd.to_datetime(old.slate_date).dt.strftime("%Y-%m-%d")
    f = pd.concat([old, f[old.columns.intersection(f.columns)]], ignore_index=True)
    cols = ARMS["PROD_MRL"]
    long_rows = lambda last: f.season.between(2017, last) & ~f.season.isin([2019, 2020])  # noqa: E731
    windows = (("2024-25 fwd", 2023, f.season.eq(2024)),
               ("2025-10..12", 2024, f.season.eq(2025) & f.date.lt("2026-01-01")),
               ("2026-01..04", 2024, f.season.eq(2025) & f.date.ge("2026-01-01")),
               ("2026-10..", 2025, f.season.eq(2026)))
    chosen, out = {}, []
    for window, last, test in windows:
        b = f[test].copy()
        tr = long_rows(last)
        if last not in chosen:
            chosen[last] = {}
            for t in ("goals", "assists"):
                kw, table = select(f[tr & f.season.lt(last)], f[f.season.eq(last)], cols, t)
                chosen[last][t] = kw
                print(f"selection (fit through {last - 1}, held out {last}) {t}:",
                      [(n, r, round(d, 3)) for n, r, d in table], "-> chosen", {k: kw[k] for k in ("max_leaf_nodes", "min_samples_leaf", "max_iter")}, flush=True)
        for arm, rows, kw in (("BASE", f.season.between(2023, last), None), ("LONG_NOCOVID", tr, None), ("TUNED", tr, "tuned")):
            a = f[rows]
            m = {t: (fit_kw(a, cols, t, chosen[last][t]) if kw else ga.fit_count(a, cols, t)) for t in ("goals", "assists")}
            b[f"{arm}_g"], b[f"{arm}_a"] = ga.predict_count(m["goals"], b), ga.predict_count(m["assists"], b)
            b[arm] = b[f"{arm}_g"] + b[f"{arm}_a"]
        out.append(b.assign(window=window))
        print(window, "done", flush=True)
    arms = ["BASE", "LONG_NOCOVID", "TUNED"]
    keep = ["window", "date", "game_id", "player_id", "realized_points", "goals", "assists", *arms, *[f"{a}_{c}" for a in arms for c in "ga"]]
    pd.concat(out)[keep].to_pickle(OUT / "predictions_p2_107.pkl")
    return 0


LG_WINDOW = 12000   # P2.110: player-games in the league's rolling rate (about 30 days of games), fixed in advance


def league_rolling(rows: pd.DataFrame, window: int | None = None) -> pd.DataFrame:
    """P2.110: league goals and assists per played player-game over the most recent ``window`` (default LG_WINDOW) player-games
    before each date (whole game dates; carries over the season break)."""
    window = LG_WINDOW if window is None else window
    day = rows.groupby("date").agg(n=("goals", "size"), g=("goals", "sum"), a=("assists", "sum")).sort_index()
    cn, cg, ca = (np.concatenate([[0], np.cumsum(day[c].to_numpy(float))]) for c in ("n", "g", "a"))
    out = []
    for i, d in enumerate(day.index):
        j = max(int(np.searchsorted(cn, cn[i] - window, side="right")) - 1, 0)
        n = cn[i] - cn[j]
        out.append((d, (cg[i] - cg[j]) / n if n else np.nan, (ca[i] - ca[j]) / n if n else np.nan))
    return pd.DataFrame(out, columns=["date", "lg_g_roll", "lg_a_roll"])


LG_WINDOWS = {"W7": 2800, "W30": 12000, "W100": 40000}   # P2.111, fixed in advance; plus STD
STD_PRIOR = 12000


def league_std(rows: pd.DataFrame, prior_n: int = STD_PRIOR) -> pd.DataFrame:
    """P2.111 STD: season to date, anchored on last season's full-season rate with weight ``prior_n`` player-games."""
    day = rows.groupby(["season", "date"]).agg(n=("goals", "size"), g=("goals", "sum"), a=("assists", "sum")).sort_index()
    full = day.groupby("season").sum()
    out = []
    for season, d in day.groupby(level="season"):
        cn, cg, ca = (np.concatenate([[0], np.cumsum(d[c].to_numpy(float))])[:-1] for c in ("n", "g", "a"))
        if season - 1 in full.index:
            pr = full.loc[season - 1]
            pg, pa, pn = pr.g / pr.n, pr.a / pr.n, prior_n
        else:
            pg = pa = 0.0; pn = 0
        n = pn + cn
        with np.errstate(invalid="ignore", divide="ignore"):
            out.append(pd.DataFrame({"date": d.index.get_level_values("date"), "lg_g_roll": (pn * pg + cg) / n,
                                     "lg_a_roll": (pn * pa + ca) / n}))
    return pd.concat(out, ignore_index=True)


def main_window(f: pd.DataFrame, drop_months: tuple[int, ...] = (), tag: str = "p2_111") -> int:
    """P2.111: choose the league-scale window on 2018-19..2023-24 (static fits), grade on 2024-25..2026-27.
    P2.112: the same with ``drop_months`` removed from every season (training, league rate, selection, grading)."""
    import json
    from backend.nhl.scripts.research_nhl_sog_weekly_refit import weeks
    seasons = [2015] + PRE_SEASONS + [2023]
    old, pm_old = frames_pre2023(seasons)
    old = old.merge(mrl_inputs_pre2023(pm_old, seasons), on=KEYS, how="left")
    old["date"] = pd.to_datetime(old.slate_date).dt.strftime("%Y-%m-%d")
    f = pd.concat([old, f[f.season.ge(2024)][old.columns.intersection(f.columns)]], ignore_index=True)
    f = f[f.season.lt(2026) | f.date.le(LAST_2026)]
    if drop_months:
        f = f[~pd.to_datetime(f.date).dt.month.isin(drop_months)]
        print("rows by season after dropping months", drop_months, f.season.value_counts().sort_index().to_dict(), flush=True)
    names = [*LG_WINDOWS, "STD"]
    for name in names:
        r = league_std(f) if name == "STD" else league_rolling(f, LG_WINDOWS[name])
        f = f.merge(r.rename(columns={"lg_g_roll": f"lg_g_{name}", "lg_a_roll": f"lg_a_{name}"}), on="date", how="left")
    f = f[f.season.ge(2016)].reset_index(drop=True)
    for name in names:
        f[f"g_rel_{name}"], f[f"a_rel_{name}"] = f.goals / f[f"lg_g_{name}"], f.assists / f[f"lg_a_{name}"]
    cols = ARMS["PROD_MRL"]
    d = pd.to_datetime(f.date)
    plain = lambda a: {k: ga.fit_count(a, cols, k) for k in ("goals", "assists")}  # noqa: E731
    scaled = lambda a, w: {"goals": fit_weighted(a, cols, f"g_rel_{w}", a[f"lg_g_{w}"].to_numpy(float)),  # noqa: E731
                           "assists": fit_weighted(a, cols, f"a_rel_{w}", a[f"lg_a_{w}"].to_numpy(float))}

    def predict(m: dict, b: pd.DataFrame, w: str | None) -> tuple[np.ndarray, np.ndarray]:
        g, a_ = ga.predict_count(m["goals"], b), ga.predict_count(m["assists"], b)
        if w:
            g, a_ = g * b[f"lg_g_{w}"].to_numpy(float), a_ * b[f"lg_a_{w}"].to_numpy(float)
        return g, a_

    ll = lambda p, y: p - y * np.log(np.clip(p, 1e-9, None))  # noqa: E731
    sel = {k: [] for k in ["PLAIN", *names]}
    for season in range(2018, 2024):
        tr, b = f[f.season.between(2016, season - 1)], f[f.season.eq(season)]
        y = b.realized_points.to_numpy(float)
        for k in sel:
            g, a_ = predict(plain(tr) if k == "PLAIN" else scaled(tr, k), b, None if k == "PLAIN" else k)
            sel[k].append(float(ll(g + a_, y).sum()))
        print("selection", season, {k: round(1000 * (v[-1] - sel["PLAIN"][-1]) / len(b), 2) for k, v in sel.items()}, flush=True)
    total = {k: sum(v) for k, v in sel.items()}
    chosen = min(names, key=lambda k: total[k])
    print("selection total minus PLAIN x1000 per row:", {k: round(1000 * (total[k] - total["PLAIN"]) / sum(
        int(f.season.eq(s_).sum()) for s_ in range(2018, 2024)), 3) for k in total}, "-> chosen", chosen, flush=True)
    out = []
    for season, label in ((2024, "2024-25"), (2025, "2025-26"), (2026, "2026-27")):
        test = f.season.eq(season)
        tr = f[f.season.between(2016, season - 1)]
        static = {"STATIC_LONG": (plain(tr), None), **{f"STATIC_LG_{w}": (scaled(tr, w), w) for w in names}}
        for mon in weeks(d[test].dt.normalize()):
            b = f[test & d.ge(mon) & d.lt(mon + pd.Timedelta(days=7))].copy()
            if b.empty:
                continue
            a = f[d.lt(mon)]
            models = {**static, "WEEKLY_LONG": (plain(a), None), "WEEKLY_LONG_LG": (scaled(a, chosen), chosen)}
            for arm, (m, w) in models.items():
                g, a_ = predict(m, b, w)
                b[f"{arm}_g"], b[f"{arm}_a"], b[arm] = g, a_, g + a_
            out.append(b.assign(window=label, week=mon.strftime("%Y-%m-%d")))
            print(label, mon.date(), "test", len(b), flush=True)
    arms = ["STATIC_LONG", *[f"STATIC_LG_{w}" for w in names], "WEEKLY_LONG", "WEEKLY_LONG_LG"]
    keep = ["window", "week", "date", "game_id", "player_id", "realized_points", "goals", "assists", *arms,
            *[f"{a}_{c}" for a in arms for c in "ga"]]
    pd.concat(out)[keep].to_pickle(OUT / f"predictions_{tag}.pkl")
    (OUT / f"{tag}_selection.json").write_text(json.dumps({"chosen": chosen, "total_log_loss": total}, indent=1))
    return 0


def main_lg(f: pd.DataFrame) -> int:
    """P2.110: STATIC/WEEKLY_LONG with and without the league's rolling rate as a fixed one-for-one scale."""
    from backend.nhl.scripts.research_nhl_sog_weekly_refit import weeks
    seasons = [2015] + PRE_SEASONS + [2023]
    old, pm_old = frames_pre2023(seasons)
    old = old.merge(mrl_inputs_pre2023(pm_old, seasons), on=KEYS, how="left")
    old["date"] = pd.to_datetime(old.slate_date).dt.strftime("%Y-%m-%d")
    f = pd.concat([old, f[f.season.ge(2024)][old.columns.intersection(f.columns)]], ignore_index=True)
    f = f[f.season.lt(2026) | f.date.le(LAST_2026)]
    f = f.merge(league_rolling(f), on="date", how="left")
    f = f[f.season.ge(2016)].reset_index(drop=True)
    f["g_rel"], f["a_rel"] = f.goals / f.lg_g_roll, f.assists / f.lg_a_roll
    cols = ARMS["PROD_MRL"]
    d = pd.to_datetime(f.date)
    plain = lambda a: {k: ga.fit_count(a, cols, k) for k in ("goals", "assists")}  # noqa: E731
    scaled = lambda a: {"goals": fit_weighted(a, cols, "g_rel", a.lg_g_roll.to_numpy(float)),  # noqa: E731
                        "assists": fit_weighted(a, cols, "a_rel", a.lg_a_roll.to_numpy(float))}
    out = []
    for season, label in ((2024, "2024-25"), (2025, "2025-26"), (2026, "2026-27")):
        test = f.season.eq(season)
        static = {"STATIC_LONG": plain(f[f.season.between(2016, season - 1)]),
                  "STATIC_LONG_LG": scaled(f[f.season.between(2016, season - 1)])}
        for mon in weeks(d[test].dt.normalize()):
            b = f[test & d.ge(mon) & d.lt(mon + pd.Timedelta(days=7))].copy()
            if b.empty:
                continue
            a = f[d.lt(mon)]
            models = {**static, "WEEKLY_LONG": plain(a), "WEEKLY_LONG_LG": scaled(a)}
            for arm, m in models.items():
                g, s_ = ga.predict_count(m["goals"], b), ga.predict_count(m["assists"], b)
                if arm.endswith("_LG"):
                    g, s_ = g * b.lg_g_roll.to_numpy(float), s_ * b.lg_a_roll.to_numpy(float)
                b[f"{arm}_g"], b[f"{arm}_a"], b[arm] = g, s_, g + s_
            out.append(b.assign(window=label, week=mon.strftime("%Y-%m-%d")))
            print(label, mon.date(), "test", len(b), "rolling g/a %.4f/%.4f" % (b.lg_g_roll.iloc[0], b.lg_a_roll.iloc[0]), flush=True)
    arms = ["STATIC_LONG", "STATIC_LONG_LG", "WEEKLY_LONG", "WEEKLY_LONG_LG"]
    keep = ["window", "week", "date", "game_id", "player_id", "realized_points", "goals", "assists", "lg_g_roll", "lg_a_roll", *arms,
            *[f"{a}_{c}" for a in arms for c in "ga"]]
    pd.concat(out)[keep].to_pickle(OUT / "predictions_p2_110.pkl")
    return 0


def main_weekly(f: pd.DataFrame) -> int:
    """P2.109: the current season in training. Each test week (Monday to Sunday) predicted by a fit on every game before that
    Monday (P2.83's scheme, ``research_nhl_sog_weekly_refit.weeks``); static comparators fit once per season as P2.108."""
    from backend.nhl.scripts.research_nhl_sog_weekly_refit import weeks
    seasons = [2015] + PRE_SEASONS + [2023]
    old, pm_old = frames_pre2023(seasons)
    old = old.merge(mrl_inputs_pre2023(pm_old, seasons), on=KEYS, how="left")
    old = old[old.season.ge(2016)]
    old["date"] = pd.to_datetime(old.slate_date).dt.strftime("%Y-%m-%d")
    f = pd.concat([old, f[f.season.ge(2024)][old.columns.intersection(f.columns)]], ignore_index=True)
    f = f[f.season.lt(2026) | f.date.le(LAST_2026)]
    cols = ARMS["PROD_MRL"]
    d = pd.to_datetime(f.date)
    fit2 = lambda a: {k: ga.fit_count(a, cols, k) for k in ("goals", "assists")}  # noqa: E731
    out = []
    for season, label in ((2025, "2025-26"), (2026, "2026-27")):
        test = f.season.eq(season)
        static = {"STATIC_LONG": fit2(f[f.season.between(2016, season - 1)]), "BASE": fit2(f[f.season.between(2023, season - 1)])}
        for mon in weeks(d[test].dt.normalize()):
            b = f[test & d.ge(mon) & d.lt(mon + pd.Timedelta(days=7))].copy()
            if b.empty:
                continue
            models = {**static, "WEEKLY_LONG": fit2(f[f.season.ge(2016) & d.lt(mon)]),
                      "WEEKLY_BASE": fit2(f[f.season.ge(2023) & d.lt(mon)])}
            for arm, m in models.items():
                b[f"{arm}_g"], b[f"{arm}_a"] = ga.predict_count(m["goals"], b), ga.predict_count(m["assists"], b)
                b[arm] = b[f"{arm}_g"] + b[f"{arm}_a"]
            out.append(b.assign(window=label, week=mon.strftime("%Y-%m-%d"),
                                current_rows=int((f.season.eq(season) & d.lt(mon)).sum())))
            print(label, mon.date(), "test", len(b), "current-season training rows", out[-1].current_rows.iloc[0], flush=True)
    arms = ["BASE", "STATIC_LONG", "WEEKLY_BASE", "WEEKLY_LONG"]
    keep = ["window", "week", "current_rows", "date", "game_id", "player_id", "realized_points", "goals", "assists", *arms,
            *[f"{a}_{c}" for a in arms for c in "ga"]]
    pd.concat(out)[keep].to_pickle(OUT / "predictions_p2_109.pkl")
    return 0


def main_p2108(f: pd.DataFrame) -> int:
    """P2.108: 2020-21 back in (WITH2021) and 2016-17 trainable (FROM2016), one older frame built from 2015-16 onward.
    2023-24 is the backfill build (operator 2026-12-03; the database build lacks MEM_ROLE/LINEUP there); 2024-25 on from the database."""
    seasons = [2015] + PRE_SEASONS + [2023]
    old, pm_old = frames_pre2023(seasons)
    old = old.merge(mrl_inputs_pre2023(pm_old, seasons), on=KEYS, how="left")
    old = old[old.season.ge(2016)]
    old["date"] = pd.to_datetime(old.slate_date).dt.strftime("%Y-%m-%d")
    f = pd.concat([old, f[f.season.ge(2024)][old.columns.intersection(f.columns)]], ignore_index=True)
    print("rows by season", f.season.value_counts().sort_index().to_dict(), flush=True)
    print("MEM_ROLE/LINEUP missing by season", f.groupby("season").sog60_hl30.apply(lambda v: round(float(v.isna().mean()), 3)).to_dict(), flush=True)
    cols = ARMS["PROD_MRL"]
    windows = (("2024-25 fwd", 2023, f.season.eq(2024)),
               ("2025-10..12", 2024, f.season.eq(2025) & f.date.lt("2026-01-01")),
               ("2026-01..04", 2024, f.season.eq(2025) & f.date.ge("2026-01-01")),
               ("2026-10..", 2025, f.season.eq(2026)))
    out = []
    for window, last, test in windows:
        b = f[test].copy()
        trains = {"BASE": f.season.between(2023, last),
                  "LONG_NOCOVID": f.season.between(2017, last) & ~f.season.isin([2019, 2020]),
                  "WITH2021": f.season.between(2017, last) & ~f.season.eq(2019),
                  "FROM2016": f.season.between(2016, last) & ~f.season.isin([2019, 2020]),
                  "FROM2016_WITH2021": f.season.between(2016, last) & ~f.season.eq(2019)}
        for arm, tr in trains.items():
            m = {k: ga.fit_count(f[tr], cols, k) for k in ("goals", "assists")}
            b[f"{arm}_g"], b[f"{arm}_a"] = ga.predict_count(m["goals"], b), ga.predict_count(m["assists"], b)
            b[arm] = b[f"{arm}_g"] + b[f"{arm}_a"]
        out.append(b.assign(window=window))
        print(window, "done", flush=True)
    arms = list(trains)
    keep = ["window", "date", "game_id", "player_id", "realized_points", "goals", "assists", *arms, *[f"{a}_{c}" for a in arms for c in "ga"]]
    pd.concat(out)[keep].to_pickle(OUT / "predictions_p2_108.pkl")
    return 0


def main_fold2023(f: pd.DataFrame) -> int:
    """P2.107 follow-up: 2023-24 built from the backfill against the database-built 2023-24 rows, and the 2023 selection
    fold (fit 2017-18, 2018-19, 2021-22, 2022-23; hold out 2023-24) scored on each version."""
    old, pm_old = frames_pre2023()
    old = old.merge(mrl_inputs_pre2023(pm_old), on=KEYS, how="left")
    seasons = PRE_SEASONS + [2023]
    new, pm_new = frames_pre2023(seasons)
    new = new.merge(mrl_inputs_pre2023(pm_new, seasons), on=KEYS, how="left")
    cols = ARMS["PROD_MRL"]
    hb = new[new.season.eq(2023)].reset_index(drop=True)
    hd = f[f.season.eq(2023)][old.columns.intersection(f.columns)].reset_index(drop=True)
    m = hd.merge(hb, on=KEYS, suffixes=("_d", "_b"))
    print(f"2023-24 rows: database {len(hd)}, backfill {len(hb)}, both {len(m)}", flush=True)
    rows = []
    for c in cols + ["goals", "assists"]:
        a, b = pd.to_numeric(m[f"{c}_d"], errors="coerce"), pd.to_numeric(m[f"{c}_b"], errors="coerce")
        both = a.notna() & b.notna()
        rows.append((c, round(float(a.mean()), 4), round(float(b.mean()), 4), round(float(a.isna().mean()), 3),
                     round(float(b.isna().mean()), 3), round(float(((a - b).abs() <= 1e-6)[both].mean()), 3),
                     round(float(np.corrcoef(a[both], b[both])[0, 1]), 4) if both.sum() > 2 else np.nan))
    t = pd.DataFrame(rows, columns=["input", "mean_db", "mean_backfill", "missing_db", "missing_backfill", "equal", "corr"])
    print(t.to_string(index=False), flush=True)
    train = old[old.season.isin([2017, 2018, 2021, 2022])]
    for name, hold in (("database 2023-24", hd.merge(hb[KEYS], on=KEYS)), ("backfill 2023-24", hb.merge(hd[KEYS], on=KEYS))):
        for tgt in ("goals", "assists"):
            kw, table = select(train, hold, cols, tgt)
            print(f"fold held out {name} {tgt}:", [(n, r, round(d, 3)) for n, r, d in table], flush=True)
    t.to_csv(OUT / "fold2023_inputs.csv", index=False)
    return 0


def WINDOWS(f: pd.DataFrame):
    return (("2025-10..12", f.season.isin([2023, 2024]), f.season.eq(2025) & f.date.lt("2026-01-01")),
            ("2026-01..04", f.season.isin([2023, 2024]), f.season.eq(2025) & f.date.ge("2026-01-01")),
            ("2026-10..", f.season.isin([2023, 2024, 2025]), f.season.eq(2026)))


def pp_history() -> pd.DataFrame:
    """P2.114: PP minutes and points per player-game, 2015-16 on, with the P2.52 PP inputs (prior 160 PP minutes).
    2015-16..2022-23 from the backfill (PP points from play-by-play, gate 100% on 2023-24; PP minutes from the stats API);
    2023-24 on from the official skater/powerplay report. Teams keyed by abbreviation throughout."""
    from backend.nhl.scripts import research_nhl_points_pp_component as ppc
    cache = OUT / "pp_history_p2_114.pkl"
    if cache.is_file():
        return pd.read_pickle(cache)
    off = ppc.pp_table()
    L23 = pd.read_pickle(PRE_LOGS / "season=2023.pkl")[["game_id", "player_id", "team_id"]].astype("int64")
    abbr = L23.merge(off[["game_id", "player_id", "team"]], on=KEYS).drop_duplicates("team_id").set_index("team_id").team
    old = []
    for s_ in range(2015, 2023):
        L = pd.read_pickle(PRE_LOGS / f"season={s_}.pkl")
        L[KEYS] = L[KEYS].astype("int64")
        pp = pd.read_pickle(PRE_LOGS / f"pp_season={s_}.pkl")
        L = L.merge(pp, on=KEYS, how="left")
        old.append(pd.DataFrame({"game_id": L.game_id, "player_id": L.player_id, "game_date": pd.to_datetime(L.game_date),
                                 "team": L.team_id.astype("int64").map(abbr), "group": np.where(L.position.eq("D"), "D", "F"),
                                 "pp_min": L.pp_toi_minutes.fillna(0), "pp_points": L.pp_points.fillna(0),
                                 "pp_goals": L.pp_goals.fillna(0), "season": s_}))
    t = pd.concat([*old, off], ignore_index=True)
    print("PP history rows by season", t.season.value_counts().sort_index().to_dict(), "teams unmapped", int(t.team.isna().sum()), flush=True)
    t = ppc.add_pp_features(t, 160.0)
    t = t[[*KEYS, "pp_min", "pp_points", "pp_goals", *ppc.PP_FEATURES]]
    t.to_pickle(cache)
    return t


def main_pp(f: pd.DataFrame) -> int:
    """P2.114: WEEKLY_LONG (BASE), + the P2.52 PP inputs (PPI), and the PP points component form (PPC), weekly refit."""
    from backend.nhl.scripts.research_nhl_sog_weekly_refit import weeks
    from backend.nhl.scripts import research_nhl_points_pp_component as ppc
    seasons = [2015] + PRE_SEASONS + [2023]
    old, pm_old = frames_pre2023(seasons)
    old = old.merge(mrl_inputs_pre2023(pm_old, seasons), on=KEYS, how="left")
    old["date"] = pd.to_datetime(old.slate_date).dt.strftime("%Y-%m-%d")
    f = pd.concat([old, f[f.season.ge(2024)][old.columns.intersection(f.columns)]], ignore_index=True)
    f = f[f.season.lt(2026) | f.date.le(LAST_2026)]
    f[KEYS] = f[KEYS].astype("int64")
    f = f.merge(pp_history(), on=KEYS, how="left")
    f = f[f.season.ge(2016)].reset_index(drop=True)
    print("PP known share by season", f.groupby("season").pp_min.apply(lambda x: round(float(x.notna().mean()), 4)).to_dict(), flush=True)
    f[["pp_points", "pp_goals"]] = f[["pp_points", "pp_goals"]].fillna(0)
    f["nonpp_goals"] = (f.goals - f.pp_goals).clip(lower=0)
    f["nonpp_assists"] = (f.assists - (f.pp_points - f.pp_goals)).clip(lower=0)
    cols = ARMS["PROD_MRL"]
    d = pd.to_datetime(f.date)
    out = []
    for season, label in ((2024, "2024-25"), (2025, "2025-26"), (2026, "2026-27")):
        test = f.season.eq(season)
        for mon in weeks(d[test].dt.normalize()):
            b = f[test & d.ge(mon) & d.lt(mon + pd.Timedelta(days=7))].copy()
            if b.empty:
                continue
            a = f[d.lt(mon)]
            for arm, feats, tg, ta in (("WEEKLY_LONG", cols, "goals", "assists"),
                                       ("PPI", cols + ppc.PP_FEATURES, "goals", "assists"),
                                       ("PPC_NONPP", cols, "nonpp_goals", "nonpp_assists")):
                g, s_ = ga.predict_count(ga.fit_count(a, feats, tg), b), ga.predict_count(ga.fit_count(a, feats, ta), b)
                b[f"{arm}_g"], b[f"{arm}_a"], b[arm] = g, s_, g + s_
            b["PPC"] = b.PPC_NONPP + b.exp_pp_points.fillna(0).clip(lower=0)
            out.append(b.assign(window=label, week=mon.strftime("%Y-%m-%d")))
            print(label, mon.date(), "test", len(b), flush=True)
    keep = ["window", "week", "date", *KEYS, "realized_points", "goals", "assists", "pp_points", "pp_min", *ppc.PP_FEATURES,
            "WEEKLY_LONG", "PPI", "PPC", "PPC_NONPP", "pp_hl30"]
    pd.concat(out)[[c for c in keep if c in out[0].columns]].to_pickle(OUT / "predictions_p2_114.pkl")
    return 0


def main() -> int:
    f, pm = frames()
    print("rows by season", f.season.value_counts().sort_index().to_dict(), flush=True)
    f = f.merge(mrl_inputs(pm), on=KEYS, how="left")
    f = f.merge(mer.positions(), on="player_id", how="left")   # position for P2.99 segments (not a model input)
    f["is_defense"] = f.is_defense.fillna(0).astype(int)
    f["date"] = pd.to_datetime(f.slate_date).dt.strftime("%Y-%m-%d")
    if "--pp" in sys.argv:   # P2.114
        return main_pp(f)
    if "--no-oct-apr" in sys.argv:   # P2.112
        return main_window(f, drop_months=(9, 10, 4, 5), tag="p2_112")
    if "--window" in sys.argv:
        return main_window(f)
    if "--lg" in sys.argv:
        return main_lg(f)
    if "--weekly" in sys.argv:
        return main_weekly(f)
    if "--p2108" in sys.argv:
        return main_p2108(f)
    if "--fold2023" in sys.argv:
        return main_fold2023(f)
    if "--tune" in sys.argv:
        return main_tune(f)
    if "--long" in sys.argv:
        return main_long(f)
    if "--conversion" in sys.argv:
        return main_conv(f)
    if "--drift" in sys.argv:
        return main_drift(f)
    if "--level" in sys.argv:
        return main_level(f, pm)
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
