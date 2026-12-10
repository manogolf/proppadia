"""Points shadow MATCHUP_SEASON (operator 2026-12-08, "Yes, add the shadow"; research `research_nhl_points_matchup.py`).

Production Points (``points_candidate_shadows.MRL_ARM``) bends with the opponent's defense about as much as the
three seasons it learned from (within-player bend 0.37); this season bends about 1.0. The arm multiplies production's
expected points by F ** (beta_season - MODEL_BETA):

- F: the opponent's goals allowed per game this season to date, blended with DEF_K games of its previous-season rate,
  over the mean of all teams' ratings that day.
- beta_season: Poisson fit of this season's player-games before the slate (points ~ baseline x F^beta; baseline =
  season-to-date points per game blended with BASE_K games of last season), shrunk toward PRIOR_BETA with the spread
  seen between seasons (PRIOR_SD).

Everything comes from stored data, strictly before the slate date: this season's postgame reconciliations
(``canonical_skater_outcomes.csv``, goals summed per team-game, shootout goals not counted) and last season's restored
player-game outcomes. Derived arm: no fitted artifact; it reads production's predictions for the same capture and
writes ``OUTPUT_ROOT/.../arm=MATCHUP_SEASON/`` beside the frozen arms. Points production from 2026-12-10 (operator,
"override the 12-13 review and send the arm into production"; ``shadow.PRODUCTION_DERIVED``).
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.optimize import minimize
from scipy.stats import poisson

from backend.nhl import points_candidate_shadows as shadow

ARM = "MATCHUP_SEASON"
BASE_ARM = shadow.MRL_ARM
# Frozen 2026-12-08 from the research run (11-16..12-07; backlog "matchup-first Points, first build").
DEF_K, BASE_K = 40, 20
PRIOR_BETA, PRIOR_SD = 0.21, 0.27      # three-season bend and its spread between seasons (2023-24..2025-26)
MODEL_BETA = 0.37                      # production's own within-player bend on 11-16..12-07
MIN_ROWS = 2000                        # this-season player-games before the fit is used (else the prior alone)
LAST_SEASON = (shadow.ROOT / "artifacts/analysis/nhl/points_official_outcome_restoration/2026-10-09/restored_v3"
               / "validation_input_2023_2025.csv.gz")
POSTGAME = shadow.ROOT / "artifacts/operational/nhl/postgame_reconciliation"
KEYS = shadow.KEYS


def _opponents(frame: pd.DataFrame) -> pd.Series:
    teams = frame.groupby("game_id").team_id.unique()
    pair = {}
    for gid, t in teams.items():
        if len(t) == 2:
            pair[(gid, t[0])], pair[(gid, t[1])] = t[1], t[0]
    return pd.Series([pair.get((g, t)) for g, t in zip(frame.game_id, frame.team_id)], index=frame.index, dtype="float")


@lru_cache(maxsize=1)
def _last_season() -> tuple[pd.Series, pd.Series, float]:
    """Previous season (2025-26): goals allowed per game by team, points per game by player, league points per game."""
    h = pd.read_csv(LAST_SEASON, usecols=["game_id", "player_id", "canonical_season", "team_id", "realized_points", "goals"],
                    low_memory=False)
    h = h[h.canonical_season == 2025].copy()
    h["opp_id"] = _opponents(h)
    ga = h.groupby(["game_id", "opp_id"]).goals.sum().groupby(level="opp_id").mean()
    return ga, h.groupby("player_id").realized_points.mean(), float(h.realized_points.mean())


def season_games(before: str) -> pd.DataFrame:
    """This season's participating player-games from the latest reconciliation of each date before ``before``."""
    season_start = f"{shadow.season_of(before)}-09-01"
    parts = []
    for d in sorted(p.name for p in POSTGAME.iterdir() if season_start <= p.name < before):
        files = sorted((POSTGAME / d).glob("*/canonical_skater_outcomes.csv"))
        if files:
            o = pd.read_csv(files[-1])
            parts.append(o[o.participation_state.astype(str).str.upper().str.startswith("PARTICIPA")])
    if not parts:
        return pd.DataFrame(columns=["date", "game_id", "player_id", "team_id", "official_points", "official_goals"])
    s = pd.concat(parts, ignore_index=True).drop_duplicates(KEYS, keep="last")
    s = s[(s.game_id // 10000) % 100 == 2]          # regular season only (game type 02; preseason is 01)
    s["date"] = s.slate_date.astype(str)
    s["opp_id"] = _opponents(s)
    return s.dropna(subset=["opp_id"])


def ratings(games: pd.DataFrame, day: str) -> pd.Series:
    """Defense factor per team id for ``day``: blended goals allowed per game over the mean rating."""
    ga_last, _, _ = _last_season()
    tg = games[games.date < day].groupby(["game_id", "opp_id"]).official_goals.sum().groupby(level="opp_id").agg(["sum", "size"])
    teams = sorted(set(ga_last.index.astype(int)) | set(tg.index.astype(int)))
    league = float(ga_last.mean())
    r = pd.Series({t: (tg["sum"].get(t, 0.0) + DEF_K * ga_last.get(t, league)) / (tg["size"].get(t, 0) + DEF_K) for t in teams})
    return r / r.mean()


def _fit(y: np.ndarray, base: np.ndarray, logf: np.ndarray) -> tuple[float, float]:
    def nll(w):
        mu = base * np.exp(w[0] + w[1] * logf)
        return float(np.sum(mu - y * np.log(mu)))
    w = minimize(nll, [0.0, 0.0], method="BFGS").x
    mu = base * np.exp(w[0] + w[1] * logf)
    X = np.column_stack([np.ones_like(logf), logf])
    return float(w[1]), float(np.sqrt(np.linalg.inv((X * mu[:, None]).T @ X)[1, 1]))


def season_beta(games: pd.DataFrame, day: str) -> dict:
    """This season's bend from player-games before ``day`` (each game rated as of its own date), shrunk to the prior."""
    g = games[games.date < day].sort_values(["player_id", "date"]).copy()
    if len(g) < MIN_ROWS:
        return {"beta": PRIOR_BETA, "beta_season": None, "se": None, "rows": int(len(g))}
    factors = {d: ratings(games, d) for d in sorted(g.date.unique())}
    g["factor"] = [factors[d].get(int(o), 1.0) for d, o in zip(g.date, g.opp_id)]
    _, prev, league = _last_season()
    grp = g.groupby("player_id")
    g["pts_prior"] = grp.official_points.cumsum() - g.official_points
    g["games_prior"] = grp.cumcount()
    rate = g.player_id.map(prev).fillna(league)
    base = ((g.pts_prior + BASE_K * rate) / (g.games_prior + BASE_K)).clip(lower=0.02)
    b, se = _fit(g.official_points.to_numpy(float), base.to_numpy(), np.log(g.factor.to_numpy()))
    w = (1 / se ** 2) / (1 / se ** 2 + 1 / PRIOR_SD ** 2)
    return {"beta": w * b + (1 - w) * PRIOR_BETA, "beta_season": b, "se": se, "rows": int(len(g))}


def constants() -> dict:
    return {"DEF_K": DEF_K, "BASE_K": BASE_K, "PRIOR_BETA": PRIOR_BETA, "PRIOR_SD": PRIOR_SD, "MODEL_BETA": MODEL_BETA}


def score_capture(capture_dir: Path, *, output_root: Path = shadow.OUTPUT_ROOT, production: bool = False) -> dict:
    """Write MATCHUP_SEASON for one capture from BASE_ARM's predictions; skips when done or not ready.
    ``production`` marks the output as the run's production Points (``shadow.PRODUCTION_DERIVED``, 2026-12-10)."""
    capture_dir = Path(capture_dir)
    out = shadow.output_dir(capture_dir, ARM, output_root)
    if (out / "summary.json").is_file():
        return {"status": "EXISTS", "path": str(capture_dir)}
    base_dir = shadow.output_dir(capture_dir, BASE_ARM, output_root)
    if not (base_dir / "predictions.csv").is_file():
        return {"status": "SKIPPED_BASE_ARM_MISSING", "path": str(capture_dir)}
    pred = pd.read_csv(base_dir / "predictions.csv")
    pred = pred.rename(columns={"game_date_x": "game_date"})   # MRL outputs from 12-07 carry game_date_x / _y
    pred = pred[KEYS + [c for c in ["game_date"] if c in pred] + ["expected_points"]]
    slate = pd.read_csv(capture_dir / "source_input_00_canonical_slate.csv")[KEYS + ["team_id", "home_team_id", "away_team_id"]]
    day = str(pd.read_csv(capture_dir / "features.csv", usecols=["slate_date"]).slate_date.iloc[0])
    frame = pred.merge(slate, on=KEYS, how="left", validate="one_to_one")
    frame["opp_id"] = np.where(frame.team_id == frame.home_team_id, frame.away_team_id, frame.home_team_id)
    games = season_games(day)
    factor = ratings(games, day)
    fit = season_beta(games, day)
    frame["opp_factor"] = frame.opp_id.map(lambda t: factor.get(int(t), 1.0) if pd.notna(t) else 1.0)
    frame["expected_points"] = frame.expected_points * frame.opp_factor ** (fit["beta"] - MODEL_BETA)
    for line in (0.5, 1.5, 2.5):
        frame[f"prob_over_{str(line).replace('.', '_')}"] = poisson.sf(int(line), frame.expected_points)
    out.mkdir(parents=True, exist_ok=False)
    cols = KEYS + [c for c in ["game_date"] if c in frame] + ["opp_id", "opp_factor"] + shadow.PRED_COLS
    frame[cols].to_csv(out / "predictions.csv", index=False, float_format="%.10g")
    summary = {"schema_version": shadow.SCHEMA, "arm": ARM, "derived_from": BASE_ARM, "slate_date": day,
               "capture_dir": str(capture_dir.relative_to(shadow.ROOT)), "rows": int(len(frame)),
               "constants": constants(),
               "beta_used": round(fit["beta"], 4), "beta_season": None if fit["beta_season"] is None else round(fit["beta_season"], 4),
               "beta_season_se": None if fit["se"] is None else round(fit["se"], 4), "season_rows": fit["rows"],
               "season_dates": int(games.date.nunique()), "factor_range": [round(float(factor.min()), 4), round(float(factor.max()), 4)],
               "scored_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
               **({"model_identity_sha256": shadow.production_model_identity()} if production else {}),
               "role": "PRODUCTION" if production else "SHADOW", "production_unchanged": not production,
               "database_writes": 0}
    (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    return {"status": "SCORED", "arms": [ARM], "rows": int(len(frame)), "path": str(capture_dir)}
