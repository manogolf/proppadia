#!/usr/bin/env python3
"""Points: a separate model for each line vs one model for all lines (operator 2026-12-11 "Test separate per-line models
against this one"; NHL Backlog P2.122).

Research only, read-only. Points 0.5 first: it carries most wagers, so a per-line model only earns its place if 0.5 holds.
One model, every line from a Poisson ladder on its expected points:
  PROD / MATCHUP_SEASON  production HGB (2f0824cf on the 2025-26 holdout; MATCHUP_SEASON live from 11-16)
  CMB                    HGB shares x TGS team level, team setting 1 (research_nhl_points_team_goal_share.combined)
  FIX                    the same with team setting 0.25 (chosen on 2025-26 at 1.5 + 2.5)
Separate per line:
  PLA   the combined model with its team setting chosen for each line on 2025-26 (the smallest per-line change)
  PL    one HGB classifier per line (P(points > line)) on production 2f0824cf's 14 inputs, training rows and tree settings
  PL_T  PL plus TGS's expected points and TGS's team-game total as inputs
TGS for the 2023-24 training rows uses that season's own role rates (warm-up season of TGS); noted, not graded.
Live inputs for PL / PL_T: each slate's last EARLY Points capture before 22:00 UTC (`features.csv`), slates where all 14
inputs are present. Output: artifacts/analysis/nhl/points_team_goal_share/2026-12-11/per_line/.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import points_candidate_shadows as pc  # noqa: E402
from backend.nhl import points_matchup_shadow as pm  # noqa: E402
from backend.nhl.scripts import research_nhl_points_team_goal_share as tgs  # noqa: E402

FROZEN = {"HL": 60.0, "C": 0.8, "K_Q": 32.0, "GAMMA": 0.5, "K_T": 30.0, "K_L": 300.0}   # P2.122, chosen on 2024-25
PROD_DIR = ROOT / "artifacts/analysis/nhl/points_hgb_pp_corrected_refit/production_2026-11-16_utah_2024"
FEATURES = ["is_home", "d10_sog_per60", "attempts_d10_per60", "player_points_last10", "current_season_points_prior",
            "current_season_games_prior", "mean_toi_last10", "mean_pp_toi_last10", "team_d10_sf_per_game",
            "last10_team_sog_share", "own_rate_k30", "own_games", "goal_rate", "assist_rate"]
EXTRA = ["tgs_mu", "tgs_team"]
OUT = tgs.OUT / "per_line"


def classifier() -> HistGradientBoostingClassifier:
    return HistGradientBoostingClassifier(max_iter=100, max_leaf_nodes=15, l2_regularization=1.0, early_stopping=False,
                                          random_state=42)


def live_features() -> pd.DataFrame:
    best = {}
    for f in pc.CAPTURE_ROOT.rglob("features.csv"):
        m = re.search(r"slate_date=(\d{4}-\d{2}-\d{2}).*captured_at=(\d{8}T\d{2})", str(f))
        if m and "phase=EARLY" in str(f) and int(m[2][-2:]) < 22:
            best[m[1]] = max(best.get(m[1], ""), str(f))
    parts = [pd.read_csv(f) for f in best.values()]
    x = pd.concat([p for p in parts if set(FEATURES) <= set(p.columns)], ignore_index=True)
    return x.drop_duplicates(["game_id", "player_id"], keep="last")[["game_id", "player_id"] + FEATURES]


def add_tgs(frame: pd.DataFrame, pg: pd.DataFrame) -> pd.DataFrame:
    team = pg.groupby(["game_id", "team_id"]).TGS.sum().rename("tgs_team")
    g = pg.join(team, on=["game_id", "team_id"])[["game_id", "player_id", "TGS", "tgs_team"]].rename(columns={"TGS": "tgs_mu"})
    return frame.merge(g, on=["game_id", "player_id"], how="left")


def fit_lines(train: pd.DataFrame, cols: list[str]) -> dict:
    X = train[cols].fillna(0.0).to_numpy(float)
    return {line: classifier().fit(X, (train.realized_points > line).astype(int)) for line in tgs.LINES}


def score_lines(models: dict, frame: pd.DataFrame, cols: list[str], name: str) -> pd.DataFrame:
    X = frame[cols].fillna(0.0).to_numpy(float)
    return pd.DataFrame({f"{name}@{line}": m.predict_proba(X)[:, 1] for line, m in models.items()}, index=frame.index)


def per_line_alpha(h: pd.DataFrame, hgb: str) -> dict:
    best = {}
    for line in tgs.LINES:
        res = {a: float(tgs.ll_p(h.assign(_m=tgs.combined(h, hgb, a)), "_m", line).mean()) for a in tgs.ALPHAS}
        best[line] = min(res, key=res.get)
    return best


def add_pla(t: pd.DataFrame, hgb: str, alphas: dict, name: str) -> pd.DataFrame:
    for line, a in alphas.items():
        t[f"{name}@{line}"] = tgs.p_over(t.assign(_m=tgs.combined(t, hgb, a)), "_m", line)
    return t


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    pg = tgs.load()
    pg["TGS"] = tgs.predict(pg, FROZEN, {})
    train = add_tgs(pd.read_csv(PROD_DIR / "training_frame_2023_2024.csv.gz"), pg).dropna(subset=EXTRA)
    hold = add_tgs(pd.read_csv(PROD_DIR / "holdout_frame_2025.csv.gz"), pg)
    pl, plt_ = fit_lines(train, FEATURES), fit_lines(train, FEATURES + EXTRA)
    report = ["# Points: separate model per line vs one model (research)", "",
              f"Training rows (2023-24 + 2024-25 with TGS): {len(train)}; per-line HGB classifiers, production inputs and settings."]

    # 2025-26 holdout
    prod = pd.read_csv(PROD_DIR / "frozen_holdout_predictions_2025.csv").rename(columns={"expected_points": "PROD"})
    h = pg[pg.season == 2025].drop(columns="is_home").merge(prod, on=["game_id", "player_id"]).merge(
        hold[["game_id", "player_id"] + FEATURES + EXTRA], on=["game_id", "player_id"])
    h["CMB"], h["FIX"] = tgs.combined(h, "PROD", 1.0), tgs.combined(h, "PROD", 0.25)
    alphas = per_line_alpha(h, "PROD")
    report.append(f"Per-line team setting chosen on 2025-26: {alphas}")
    h = add_pla(h, "PROD", alphas, "PLA")
    h = h.join(score_lines(pl, h, FEATURES, "PL")).join(score_lines(plt_, h, FEATURES + EXTRA, "PL_T"))
    arms = ["PLA", "PROD", "CMB", "FIX", "PL", "PL_T"]
    report += tgs.compare(h, arms, "2025-26 holdout (one model vs per line; first arm vs PROD)")
    for a in ("PL", "PL_T", "PLA"):
        report += [line for line in tgs.compare(h, [a, "PROD"], f"2025-26 holdout, {a} vs PROD")[:5]]

    # 2026-27 live from 11-16, beside MATCHUP_SEASON
    live = pg[(pg.season == 2026) & (pg.date >= "2026-11-16") & (pg.date <= tgs.LIVE_END)].drop(columns="is_home")
    live = live.merge(tgs.arm_preds(pm.ARM).rename(columns={"expected_points": "MATCHUP_SEASON"}), on=["game_id", "player_id"])
    live = live.merge(add_tgs(live_features(), pg), on=["game_id", "player_id"])
    live["CMB"], live["FIX"] = tgs.combined(live, "MATCHUP_SEASON", 1.0), tgs.combined(live, "MATCHUP_SEASON", 0.25)
    live = add_pla(live, "MATCHUP_SEASON", alphas, "PLA")
    live = live.join(score_lines(pl, live, FEATURES, "PL")).join(score_lines(plt_, live, FEATURES + EXTRA, "PL_T"))
    arms = ["PLA", "MATCHUP_SEASON", "CMB", "FIX", "PL", "PL_T"]
    report += tgs.compare(live, arms, "2026-27 from 11-16 (first arm vs MATCHUP_SEASON)")
    for a in ("CMB", "PL", "PL_T"):
        report += [line for line in tgs.compare(live, [a, "MATCHUP_SEASON"], f"2026-27 from 11-16, {a} vs MATCHUP_SEASON")[:5]]
    lines, roi = tgs.market(live, arms)
    report += ["\n# Market, 11-16..12-10"] + lines
    roi.to_csv(OUT / "roi_from_1116.csv", index=False)
    (OUT / "report.md").write_text("\n".join(report) + "\n")
    print("\n".join(report))
    print(f"NHL_POINTS_PER_LINE={OUT / 'report.md'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
