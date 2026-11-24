#!/usr/bin/env python3
"""SOG: does the role change (this season's usage vs last season's) help V2 as an input? (P2.44, 2026-11-24)

Research only, read-only (operator: "testing role change as an input ... move to the front of the line").
Every model generation has overstated SOG Overs, most on players whose role shrank (P2.44 role-down
check, 2026-11-24). V2's 5/10/20-game windows run across the season boundary and it has no input for
last season's ice time, so early in a season it can price a player on last season's role without
knowing the role changed. The role inputs, all strict prior:

  toi_prior_season, pp_prior_season   last season's mean TOI and PP TOI per game
  pp_season                           this season's mean PP TOI so far (V2 has only last-10 PP)
  toi_change, pp_change               this season so far minus last season

  A       V2 recipe (sog_hgb_features.FEATURES)
  ROLE    A + all five
  ROLE_D  A + toi_change, pp_change

Windows: early-season holdout (fit 2024-25, score 2025-10..12, the window where role changes
matter), late holdout (fit 2024-25 + 2025-26 before 2026-01, score 2026-01..04, V2's usual test),
live (fit both seasons, score the graded 2026-27 rows 10-25..11-23 beside production and, on
two-sided lines, the market). Rows are split by the input watch's role read (season so far vs last
season: TOI 2.5+ or PP 1.0+ minutes per game, 5+ games this season, 20+ last season).
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import poisson

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl.input_watch import ROLE_MIN_GAMES, ROLE_MIN_PRIOR_GAMES, ROLE_PP_DELTA, ROLE_TOI_DELTA  # noqa: E402
from backend.nhl.scripts import build_nhl_weekly_model_evaluation as weekly  # noqa: E402
from backend.nhl.scripts import research_nhl_points_hgb_month_end_refit as base  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_game_lines_ppunit as glp  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_situation_ablation as abl  # noqa: E402
from backend.nhl.sog_hgb_features import FEATURES, _roll  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/sog_role_change_input_2026-11-24"
KEYS = ["game_id", "player_id"]
ROLE = ["toi_prior_season", "pp_prior_season", "pp_season", "toi_change", "pp_change"]
SETS = {"A": FEATURES, "ROLE": FEATURES + ROLE, "ROLE_D": FEATURES + ["toi_change", "pp_change"]}
LIVE_START, LIVE_END = "2026-10-25", "2026-11-23"


def add_role(f: pd.DataFrame) -> pd.DataFrame:
    """Strict-prior role inputs; ``f`` is sog_hgb_features.build output (sorted by player and date)."""
    f = f.sort_values(["player_id", "game_date", "game_id"]).reset_index(drop=True)
    ps = ["player_id", "season"]
    f["pp_season"] = _roll(f, ps, "pp_toi_minutes", None, "mean")
    prior = f.groupby(ps).agg(toi_prior_season=("toi_minutes", "mean"), pp_prior_season=("pp_toi_minutes", "mean"),
                              prior_games=("toi_minutes", "size")).reset_index()
    prior["season"] += 1
    f = f.merge(prior, on=ps, how="left")
    f["toi_change"] = f.toi_season - f.toi_prior_season
    f["pp_change"] = f.pp_season - f.pp_prior_season
    eligible = (f.games_season >= ROLE_MIN_GAMES) & (f.prior_games >= ROLE_MIN_PRIOR_GAMES)
    up = (f.toi_change >= ROLE_TOI_DELTA) | (f.pp_change >= ROLE_PP_DELTA)
    down = (f.toi_change <= -ROLE_TOI_DELTA) | (f.pp_change <= -ROLE_PP_DELTA)
    f["role"] = np.select([~eligible, up & down, up, down], ["not read", "mixed", "up", "down"], "no change")
    return f


def by_role(f: pd.DataFrame, cols: list[str], ref: str) -> pd.DataFrame:
    """Per role group: Over 1.5 level (mean P vs actual) and paired Poisson log loss vs ``ref``."""
    rows = []
    for role, g in [("ALL", f)] + list(f.groupby("role")):
        y = g.shots_on_goal.to_numpy(int)
        row = {"role": role, "n": len(g), "players": g.player_id.nunique(), "over_1_5_actual": float((y >= 2).mean())}
        for c in cols:
            p = poisson.sf(1, g[c].clip(0.02).to_numpy())
            row[f"{c}_p_over_1_5"] = float(p.mean())
            row[f"{c}_ll_1_5"] = float(base.log_loss_rows(p, (y >= 2).astype(float)).mean())
            if c != ref and len(g) > 30:
                r = research.paired_ci(g, c, ref)
                row[f"{c}_minus_{ref}_x1000"] = round(r["mean"] * 1e3, 2)
                row[f"{c}_ci95_x1000"] = [round(v * 1e3, 2) for v in r["ci95"]]
        rows.append(row)
    return pd.DataFrame(rows)


def fit_score(train: pd.DataFrame, test: pd.DataFrame) -> pd.DataFrame:
    test = test.copy()
    for k, cols in SETS.items():
        test[k] = abl._fit(train, cols).predict(test[cols].astype(float).to_numpy())
    return test


def live_rows() -> pd.DataFrame:
    parts = []
    for day in weekly._days(LIVE_START, LIVE_END):
        s = weekly._summary(day)
        if s:
            r = weekly._cached_rows("sog", day, s["summary_identity"])
            if not r.empty:
                parts.append(r[r.line.eq(1.5)][KEYS + ["p_over"]])
    t = pd.concat(parts, ignore_index=True)
    t[KEYS] = t[KEYS].astype("int64")
    return t.drop_duplicates(KEYS).rename(columns={"p_over": "production_p_over_1_5"})


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    logs, pos = research.pull()
    frame = research.build(logs, pos)
    frame["game_id"], frame["player_id"] = frame.game_id.astype("int64"), frame.player_id.astype("int64")
    f = add_role(frame)
    ok = f.toi_avg_10.notna() & f.shrunk_lambda_180.notna()
    s24, s25 = f[f.season.eq(2024) & ok], f[f.season.eq(2025) & ok]
    cut, end = pd.Timestamp(abl.HOLDOUT_START), pd.Timestamp(abl.HOLDOUT_END)
    summary: dict = {"sets": SETS, "role_rule": {"toi": ROLE_TOI_DELTA, "pp": ROLE_PP_DELTA, "min_games": ROLE_MIN_GAMES,
                                                  "min_prior_games": ROLE_MIN_PRIOR_GAMES}}
    pd.set_option("display.width", 260)
    windows = {
        "early_holdout_2025_oct_dec": (s24, s25[s25.game_date < cut]),
        "late_holdout_2026_jan_apr": (pd.concat([s24, s25[s25.game_date < cut]]), s25[(s25.game_date >= cut) & (s25.game_date < end)]),
    }
    for name, (train, test) in windows.items():
        t = fit_score(train, test)
        tab, roles = glp.scores(t, list(SETS), "A"), by_role(t, list(SETS), "A")
        tab.round(5).to_csv(OUT / f"{name}.csv", index=False)
        roles.round(4).to_csv(OUT / f"{name}_by_role.csv", index=False)
        summary[name] = {"train_rows": int(len(train)), "rows": int(len(t)), "role_counts": t.role.value_counts().to_dict()}
        print(name); print(tab.round(4).to_string(index=False)); print(roles.round(4).to_string(index=False))
    # Live
    graded = live_rows()
    live = f[f.season.eq(2026) & ok].merge(graded, on=KEYS, how="inner")
    live = fit_score(pd.concat([s24, s25]), live)
    tab = glp.scores(live, list(SETS), "A")
    roles = by_role(live, list(SETS), "A")
    prod = []
    for role, g in [("ALL", live)] + list(live.groupby("role")):
        y = (g.shots_on_goal >= 2).astype(float).to_numpy()
        prod.append({"role": role, "production_p_over_1_5": float(g.production_p_over_1_5.mean()),
                     "production_ll_1_5": float(base.log_loss_rows(g.production_p_over_1_5.clip(1e-6, 1 - 1e-6).to_numpy(), y).mean())})
    roles = roles.merge(pd.DataFrame(prod), on="role")
    tab.round(5).to_csv(OUT / "live.csv", index=False)
    roles.round(4).to_csv(OUT / "live_by_role.csv", index=False)
    print("live"); print(tab.round(4).to_string(index=False)); print(roles.round(4).to_string(index=False))
    # Two-sided lines vs market (every line, live)
    mk = glp.market_rows(sorted(live.game_date.dt.strftime("%Y-%m-%d").unique())).merge(live, on=KEYS)
    yy = (mk.shots_on_goal > mk.line).astype(float).to_numpy()
    t = mk.line.astype(int).to_numpy()
    vs = {}
    for role, idx in [("ALL", np.ones(len(mk), bool))] + [(r, (mk.role == r).to_numpy()) for r in ("down", "up", "no change", "not read")]:
        if not idx.any():
            continue
        row = {"rows": int(idx.sum()), "market": float(base.log_loss_rows(mk.market_p_over.to_numpy()[idx], yy[idx]).mean()),
               "market_p_over": float(mk.market_p_over.to_numpy()[idx].mean()), "actual_over": float(yy[idx].mean())}
        for k in SETS:
            p = poisson.sf(t, mk[k].to_numpy())
            row[k] = float(base.log_loss_rows(p[idx], yy[idx]).mean())
            row[f"{k}_p_over"] = float(p[idx].mean())
        if idx.sum() > 30:
            for k in ("ROLE", "ROLE_D"):
                d = base.paired_bootstrap(base.log_loss_rows(poisson.sf(t, mk[k].to_numpy())[idx], yy[idx]),
                                          base.log_loss_rows(poisson.sf(t, mk.A.to_numpy())[idx], yy[idx]),
                                          mk.slate_date.to_numpy()[idx] if "slate_date" in mk else mk.game_date.to_numpy()[idx])
                row[f"{k}_minus_A_x1000"] = [round(d["mean_diff"] * 1e3, 2), [round(c * 1e3, 2) for c in d["ci95"]]]
        vs[role] = row
    summary["live"] = {"rows": int(len(live)), "role_counts": live.role.value_counts().to_dict(), "two_sided": vs}
    (OUT / "summary.json").write_text(json.dumps(summary, indent=1, default=str) + "\n")
    print(json.dumps(vs, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
