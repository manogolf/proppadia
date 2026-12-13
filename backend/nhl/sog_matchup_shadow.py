"""SOG shadow MATCHUP_SOG (operator 2026-12-09, "add the shadow"; research `research_nhl_sog_matchup_bend.py`).

Hockey's opponent bend for shots is large and steady (Poisson sog ~ baseline x F^b: b +0.78, +0.86, +0.77 in 2023-24,
2024-25, 2026-27 to date); production V2 bends about +0.43, half. The arm multiplies V2's expected SOG by
F ** (b_season - MODEL_B):

- F: the opponent's shots allowed per game this season to date, blended with DEF_K games of its previous-season rate,
  over the mean of all teams' ratings that day.
- b_season: Poisson fit of this season's player-games before the slate (sog ~ baseline x F^b; baseline = season-to-date
  SOG per game blended with BASE_K games of last season), shrunk toward PRIOR_B with the spread seen between seasons.

Opponent only: the research arm also moved own-team shots for, a gap of +0.06 this season; left out here.
Everything comes from stored data strictly before the slate date: this season's postgame reconciliations
(``official_sog``) and last season's stored skater history. Derived arm: no fitted artifact; it reads V2's expected SOG
from the run's ``sog_hgb_features.csv`` and writes ``OUTPUT_ROOT/.../arm=MATCHUP_SOG/`` beside the frozen arms, in their
columns. SOG production from 2026-12-13 (operator, "Switch to matchup sog"; ``sog_hgb_count_model.PRODUCTION_DERIVED``):
the daily run calls ``production_predictions`` on V2's production file; this module's shadow output keeps running beside it.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import poisson

from backend.nhl import points_matchup_shadow as pm
from backend.nhl import sog_candidate_shadows as shadow

ARM = "MATCHUP_SOG"
FIRST_SLATE = "2026-11-16"            # graded from the SOG shadows' first slate (11-16..12-08 scored after the fact)
# Frozen 2026-12-09 from the research run (backlog P2.116 "SOG matchup bend").
DEF_K, BASE_K = 40, 20
PRIOR_B, PRIOR_SD = 0.82, 0.05        # 2023-24 and 2024-25 bends (+0.78, +0.86) and their spread
MODEL_B = 0.43                        # V2's own bend (2025-26 +0.42, 2026-27 +0.43)
MIN_ROWS = 2000
# Variant with a fixed extra bend of 0.5 over V2 (operator 2026-12-11 "yes add it"; backlog P2.52 opponent bend test:
# on the plays where 0.5 and MATCHUP's ~0.38 disagree, 0.5 was ahead by about 1.4 SE). Same inputs, one number changed.
ARM_E50, EXTRA_E50 = "MATCHUP_SOG_E50", 0.5
ARMS = (ARM, ARM_E50)
HISTORY = shadow.MEM_ROLE_HISTORY      # stored skater history 2023-24..2025-26 (player, game, SOG)
KEYS = shadow.KEYS
# Production (2026-12-13): the model name its rows are recorded under, and the row label in ``poisson_source``.
PRODUCTION_IDENTITY = "NHL_SOG_COUNT_HGB_V2_MATCHUP"
PRODUCTION_SOURCE = "hgb_matchup"


@lru_cache(maxsize=1)
def _last_season() -> tuple[pd.Series, pd.Series, float]:
    """2025-26: shots allowed per game by team, SOG per game by player, league SOG per game."""
    h = pd.read_csv(HISTORY, usecols=["player_id", "game_id", "shots_on_goal"])
    h = h[(h.game_id // 1_000_000 == 2025) & ((h.game_id // 10000) % 100 == 2)]
    t = pd.read_csv(pm.LAST_SEASON, usecols=["game_id", "player_id", "team_id", "canonical_season"], low_memory=False)
    t = t[t.canonical_season == 2025].drop_duplicates(KEYS)
    h = h.merge(t[KEYS + ["team_id"]], on=KEYS, how="inner")
    h["opp_id"] = pm._opponents(h)
    sa = h.groupby(["game_id", "opp_id"]).shots_on_goal.sum().groupby(level="opp_id").mean()
    return sa, h.groupby("player_id").shots_on_goal.mean(), float(h.shots_on_goal.mean())


def ratings(games: pd.DataFrame, day: str) -> pd.Series:
    """Opponent factor per team id for ``day``: blended shots allowed per game over the mean rating."""
    sa_last, _, _ = _last_season()
    tg = games[games.date < day].groupby(["game_id", "opp_id"]).official_sog.sum().groupby(level="opp_id").agg(["sum", "size"])
    teams = sorted(set(sa_last.index.astype(int)) | set(tg.index.astype(int)))
    league = float(sa_last.mean())
    r = pd.Series({t: (tg["sum"].get(t, 0.0) + DEF_K * sa_last.get(t, league)) / (tg["size"].get(t, 0) + DEF_K) for t in teams})
    return r / r.mean()


def season_bend(games: pd.DataFrame, day: str) -> dict:
    """This season's opponent bend from player-games before ``day`` (each rated as of its own date), shrunk to the prior."""
    g = games[games.date < day].sort_values(["player_id", "date"]).copy()
    if len(g) < MIN_ROWS:
        return {"b": PRIOR_B, "b_season": None, "se": None, "rows": int(len(g))}
    factors = {d: ratings(games, d) for d in sorted(g.date.unique())}
    g["factor"] = [factors[d].get(int(o), 1.0) for d, o in zip(g.date, g.opp_id)]
    _, prev, league = _last_season()
    grp = g.groupby("player_id")
    rate = g.player_id.map(prev).fillna(league)
    base = (((grp.official_sog.cumsum() - g.official_sog) + BASE_K * rate) / (grp.cumcount() + BASE_K)).clip(lower=0.05)
    b, se = pm._fit(g.official_sog.to_numpy(float), base.to_numpy(), np.log(g.factor.to_numpy()))
    w = (1 / se ** 2) / (1 / se ** 2 + 1 / PRIOR_SD ** 2)
    return {"b": w * b + (1 - w) * PRIOR_B, "b_season": b, "se": se, "rows": int(len(g))}


def constants() -> dict:
    return {"DEF_K": DEF_K, "BASE_K": BASE_K, "PRIOR_B": PRIOR_B, "PRIOR_SD": PRIOR_SD, "MODEL_B": MODEL_B}


def production_components() -> list[tuple[str, Path]]:
    """Files the production step depends on, for the run's fitted-model evidence."""
    return [("matchup_scorer", Path(__file__).resolve()), ("matchup_inputs", Path(pm.__file__).resolve()),
            ("matchup_last_season_sog", Path(HISTORY)), ("matchup_last_season_teams", Path(pm.LAST_SEASON))]


def production_predictions(v2: pd.DataFrame, slate_date: str) -> tuple[pd.DataFrame, dict]:
    """V2's production wide file with each model row's expected SOG bent to the opponent, in the same layout.

    Rows the retired formula priced (``formula_fallback``) stay as they are. Raises when an opponent has no rating or a
    result is not usable; the daily run then keeps V2 for the slate."""
    from backend.nhl.sog_hgb_count_model import fill_ladder
    games = pm.season_games(slate_date)
    factor, fit = ratings(games, slate_date), season_bend(games, slate_date)
    extra = float(fit["b"] - MODEL_B)
    out = v2.copy()
    model = out.poisson_source.eq("hgb_count")
    if not model.any():
        raise ValueError("SOG_MATCHUP_NO_MODEL_ROWS")
    f = pd.to_numeric(out.loc[model, "opponent_id"], errors="coerce").map(factor)
    if f.isna().any() or not np.isfinite(extra):
        raise ValueError("SOG_MATCHUP_OPPONENT_RATING_MISSING")
    bent = out.loc[model, "expected_sog"].astype(float) * f ** extra
    if not np.isfinite(bent).all() or bent.lt(0).any():
        raise ValueError("SOG_MATCHUP_EXPECTED_SOG_INVALID")
    out.loc[model, "expected_sog"] = bent
    out.loc[model, "poisson_source"] = PRODUCTION_SOURCE
    out = fill_ladder(out)
    if list(out.columns) != list(v2.columns) or len(out) != len(v2):
        raise ValueError("SOG_MATCHUP_LAYOUT_MISMATCH")
    return out, {"arm": ARM, "status": "PRODUCTION", "extra_bend": round(extra, 4), "b_used": round(float(fit["b"]), 4),
                 "season_rows": fit["rows"], "model_rows": int(model.sum()),
                 "factor_range": [round(float(f.min()), 4), round(float(f.max()), 4)], "constants": constants()}


def score_run(capture_dir: Path, slate_date: str, *, runs_root: Path = shadow.RUNS_ROOT,
              output_root: Path = shadow.OUTPUT_ROOT, arm: str = ARM) -> dict:
    """Write MATCHUP_SOG (or ``ARM_E50``) for one daily run from V2's expected SOG; skips when done or V2 features
    are missing. MATCHUP_SOG bends by this season's fitted b minus V2's; MATCHUP_SOG_E50 by a fixed 0.5."""
    if arm not in ARMS:
        raise ValueError(f"UNKNOWN_MATCHUP_ARM:{arm}")
    capture_dir = Path(capture_dir)
    run_id = shadow.run_id_of(capture_dir)
    out = shadow.output_dir(slate_date, run_id, arm, output_root)
    if (out / "summary.json").is_file():
        return {"status": "EXISTS", "run_id": run_id}
    feats = Path(runs_root) / run_id / "sog_hgb_features.csv"
    if not feats.is_file():
        return {"status": "SKIPPED_NO_V2_FEATURES", "run_id": run_id}
    f = pd.read_csv(feats, usecols=KEYS + ["hgb_expected_sog"]).drop_duplicates(KEYS)
    slate = pd.read_csv(capture_dir / "source_input_00_canonical_slate.csv")[KEYS + ["team_id", "home_team_id", "away_team_id"]]
    frame = f.merge(slate.drop_duplicates(KEYS), on=KEYS, how="inner", validate="one_to_one")
    frame["opp_id"] = np.where(frame.team_id == frame.home_team_id, frame.away_team_id, frame.home_team_id)
    games = pm.season_games(slate_date)
    factor = ratings(games, slate_date)
    fit = season_bend(games, slate_date)
    frame["opp_factor"] = frame.opp_id.map(lambda t: factor.get(int(t), 1.0) if pd.notna(t) else 1.0)
    frame["eligible"] = frame.hgb_expected_sog.notna()
    frame["production_expected_sog"] = frame.hgb_expected_sog.astype(float)
    extra = EXTRA_E50 if arm == ARM_E50 else fit["b"] - MODEL_B
    frame["expected_sog"] = frame.production_expected_sog * frame.opp_factor ** extra
    frame = frame.dropna(subset=["expected_sog"])
    for line in shadow.LINES:
        frame[f"p_over_{str(line).replace('.', '_')}"] = poisson.sf(int(line), frame.expected_sog.to_numpy())
    out.mkdir(parents=True, exist_ok=False)
    cols = KEYS + ["team_id", "opp_id", "opp_factor", "eligible", "production_expected_sog", "expected_sog"] + \
        [f"p_over_{str(x).replace('.', '_')}" for x in shadow.LINES]
    frame[cols].to_csv(out / "predictions.csv", index=False, float_format="%.10g")
    summary = {"schema_version": shadow.SCHEMA, "arm": arm, "extra_bend": round(float(extra), 4), "derived_from": "V2 (run hgb_expected_sog)", "slate_date": slate_date,
               "run_id": run_id, "v2_features": str(feats.relative_to(shadow.ROOT)), "rows": int(len(frame)),
               "constants": constants(),
               "b_used": round(fit["b"], 4), "b_season": None if fit["b_season"] is None else round(fit["b_season"], 4),
               "b_season_se": None if fit["se"] is None else round(fit["se"], 4), "season_rows": fit["rows"],
               "factor_range": [round(float(factor.min()), 4), round(float(factor.max()), 4)],
               "scored_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
               "role": "SHADOW", "production_unchanged": True, "database_writes": 0}
    (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    return {"status": "SCORED", "arms": [arm], "rows": int(len(frame)), "run_id": run_id}
