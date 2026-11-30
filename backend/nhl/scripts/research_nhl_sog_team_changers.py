#!/usr/bin/env python3
"""Research (P2.68): does the SOG model overstate players who changed teams? Read-only.

Rules pre-registered in docs/NHL Backlog.md P2.68 (2026-11-30). No production change.
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))

from backend.nhl import sog_hgb_count_model as hgb  # noqa: E402
from backend.nhl.database_access import database_url  # noqa: E402
from backend.nhl.scripts import build_nhl_weekly_model_evaluation as weekly  # noqa: E402
from backend.nhl.scripts import run_nhl_points_hgb_pp_corrected_refit as refit  # noqa: E402
from backend.nhl.sog_hgb_features import BASE_KW, build, fit, normalize_logs, position_groups, predict  # noqa: E402

START, END, NICHUSHKIN = "2026-10-25", "2026-11-28", 8477501
MIN_PRIOR, MIN_NOW, GAP = 20, 5, 1.0


def groups(frame: pd.DataFrame) -> pd.DataFrame:
    """CHANGER/STAYER and GAP group per player-game (NaN group when not qualifying)."""
    f = frame.sort_values(["player_id", "game_date", "game_id"]).copy()
    last = (f.groupby(["player_id", "season"]).agg(prior_team=("team_id_bound", "last"),
                                                  prior_games=("game_id", "size")).reset_index())
    last["season"] += 1
    f = f.merge(last, on=["player_id", "season"], how="left")
    ok = f.prior_games.ge(MIN_PRIOR) & f.games_season.ge(MIN_NOW) & f.sog60_prior_season.notna() & f.sog60_season.notna()
    f["team"] = np.where(f.team_id_bound.eq(f.prior_team), "STAYER", "CHANGER")
    gap = f.sog60_prior_season - f.sog60_season
    f["gap"] = np.select([gap.ge(GAP), gap.le(-GAP)], ["HIGH", "LOW"], "NEAR")
    return f[ok]


def cluster_mean_se(values: pd.Series, ids: pd.Series) -> tuple[float, float]:
    mean = values.mean()
    total = (values - mean).groupby(ids).sum()
    k = len(total)
    return mean, float(np.sqrt((total ** 2).sum() * k / (k - 1)) / len(values)) if k > 1 else np.nan


def ratio_se(actual: pd.Series, expected: pd.Series, ids: pd.Series) -> tuple[float, float]:
    ratio = actual.sum() / expected.sum()
    resid = (actual - ratio * expected).groupby(ids).sum()
    k = len(resid)
    return ratio, float(np.sqrt((resid ** 2).sum() * k / (k - 1)) / expected.sum()) if k > 1 else np.nan


def history(season: int, slate_date: str):
    logs, pos, _ = hgb.load_history(database_url("research", environ=refit.research_env()), slate_date=slate_date,
                                    season=season, game_ids=[])
    return build(normalize_logs(logs), position_groups(pos))


def live(frame: pd.DataFrame) -> None:
    g = groups(frame[frame.season.eq(2026)].pipe(lambda d: pd.concat([frame[frame.season.eq(2025)], d])))
    g = g[g.season.eq(2026)][["game_id", "player_id", "team", "gap", "sog60_prior_season", "sog60_season"]]
    parts = []
    for day in weekly._days(START, END):
        summary = weekly._summary(day)
        if summary is None:
            continue
        rows = weekly._cached_rows("sog", day, summary["summary_identity"])
        if rows.empty:
            continue
        files = sorted((weekly.CACHE / "two_sided").glob(f"{day}_*_v3.json"), key=lambda p: int(p.stem.split("_")[1]))
        if not files:
            print("no two-sided cache", day)
            continue
        import json
        keys = json.loads(files[-1].read_text())["sog"]
        rows = rows.copy()
        rows["market"] = weekly.market_p_over(rows, keys)
        if rows.empty or keys is None:
            print("no SOG quotes", day)
        parts.append(rows)
    r = pd.concat(parts, ignore_index=True)
    r = r[r.market.notna() & r.grading_state.isin(["WIN", "LOSS"])]
    r["y"] = np.where(r.selected_side.eq("OVER"), r.grading_state.eq("WIN"), r.grading_state.eq("LOSS")).astype(int)
    r = r.merge(g, on=["game_id", "player_id"], how="left", validate="many_to_one")
    print("rows", len(r), "slates", r.slate_date.nunique(), "qualifying", int(r.team.notna().sum()), "dates", r.slate_date.min(), r.slate_date.max())
    r = r[r.team.notna()]
    p = r.p_over.clip(.001, .999)
    k = r.market.clip(.001, .999)
    r["dll"] = 1000 * (-(r.y * np.log(p) + (1 - r.y) * np.log(1 - p)) + (r.y * np.log(k) + (1 - r.y) * np.log(1 - k)))
    r["version"] = np.where(r.slate_date.astype(str) < hgb.V2_FIRST_SLATE, "V1", "V2")

    def line(label, x):
        if x.empty:
            print(f"{label:58s} n=0")
            return
        m, se = cluster_mean_se(x.dll, x.player_id)
        print(f"{label:58s} n={len(x):4d} players={x.player_id.nunique():3d} over={x.y.mean():.3f} model={x.p_over.mean():.3f} "
              f"market={x.market.mean():.3f} dLL={m:+.1f} (SE {se:.1f}, z {m / se if se else np.nan:+.2f})")
    for ln in (1.5, 2.5, 3.5):
        x = r[r.line.eq(ln)]
        key = x[x.team.eq("CHANGER") & x.gap.eq("HIGH") & (x.p_over - x.market).ge(.05)]
        line(f"KEY {ln} CHANGER HIGH model 5+ above", key)
        line(f"KEY {ln} without Nichushkin", key[key.player_id.ne(NICHUSHKIN)])
        line(f"    {ln} STAYER HIGH model 5+ above", x[x.team.eq("STAYER") & x.gap.eq("HIGH") & (x.p_over - x.market).ge(.05)])
        for v in ("V1", "V2"):
            line(f"KEY {ln} CHANGER HIGH 5+ {v}", key[key.version.eq(v)])
        for t in ("CHANGER", "STAYER"):
            for gp in ("HIGH", "NEAR", "LOW"):
                line(f"    {ln} {t} {gp} all", x[x.team.eq(t) & x.gap.eq(gp)])


def holdout(frame: pd.DataFrame) -> None:
    f = frame.copy()
    elig = f.toi_avg_10.notna() & f.shrunk_lambda_180.notna()
    train = f[f.season.eq(2024) & elig]
    test = groups(f[f.season.isin([2024, 2025])])
    test = test[test.season.eq(2025) & test.toi_avg_10.notna() & test.shrunk_lambda_180.notna()].copy()
    test["exp"] = predict(fit(train, BASE_KW), test)
    print("\nholdout train", len(train), "test", len(test))
    out = {}
    for gp in ("HIGH", "NEAR", "LOW"):
        for t in ("CHANGER", "STAYER"):
            x = test[test.team.eq(t) & test.gap.eq(gp)]
            out[gp, t] = ratio_se(x.shots_on_goal, x.exp, x.player_id)
            print(f"{gp:5s} {t:8s} n={len(x):5d} players={x.player_id.nunique():3d} actual={x.shots_on_goal.mean():.3f} "
                  f"expected={x.exp.mean():.3f} ratio={out[gp, t][0]:.4f} (SE {out[gp, t][1]:.4f}) "
                  f"over1.5 actual={x.shots_on_goal.ge(2).mean():.3f}")
        d = out[gp, "CHANGER"][0] - out[gp, "STAYER"][0]
        se = np.hypot(out[gp, "CHANGER"][1], out[gp, "STAYER"][1])
        print(f"{gp} CHANGER minus STAYER {d:+.4f} (SE {se:.4f}, z {d / se:+.2f})")


if __name__ == "__main__":
    live(history(2026, "2026-11-30"))
    holdout(history(2025, "2026-06-30"))
