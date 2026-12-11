#!/usr/bin/env python3
"""Points as team goals x involvement share (operator 2026-12-11: "let's build a new model using untried approaches" -> Points).

Research only, read-only. A new structure, not an HGB: every point is a share of one of the team's goals, so
    points ~ Poisson(lambda_team x q_player)            (a player gets at most one point per team goal: exact thinning)
  lambda_team = L x OFF_team x DEF_opp x HOME           expected team goals tonight
      L        league goals per team-game, this season before the date, plus K_L team-games of last season
                 (rising scoring flows straight into every player)
      OFF/DEF  team goals for / opponent goals against per game over L, this season before the date plus K_T games
                 of the team's own last-season ratio
      HOME     home / away goal ratio from earlier seasons
  q_player = his points per team goal in the games he played, decayed per game (half-life HL games, carry C across
             a season break), plus K_Q team goals of his role's rate (role = position F/D/unknown x decayed TOI band
             x decayed PP TOI band, rates from earlier seasons only), times (TOI last 3 / decayed TOI) ^ GAMMA
             (role changes move his share).
No fitted model, no calibration layer, no market input. Parameters are chosen on the 2024-25 season (2023-24 warm-up)
and then frozen; tested on 2025-26 against the production model's frozen holdout (2f0824cf) and on 2026-27 live slates
against the 2f0824cf captures, the MRL and MATCHUP_SEASON shadows and the market.
History: restored official outcomes 2023-2025 (`points_matchup_shadow.LAST_SEASON`); this season: postgame
reconciliations (`points_matchup_shadow.season_games`); home flags and PP TOI from the latest Points capture's skater
logs; positions from the roster observations. Output: artifacts/analysis/nhl/points_team_goal_share/<run date>/.
"""
from __future__ import annotations

import glob
import itertools
import json
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import poisson

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import points_candidate_shadows as pc  # noqa: E402
from backend.nhl import points_matchup_shadow as pm  # noqa: E402
from backend.nhl import points_team_goal_share as core  # noqa: E402
from backend.nhl.points_team_goal_share import combined, player_share, team_lambda  # noqa: E402,F401
from backend.nhl import two_sided_lines  # noqa: E402
from backend.nhl.scripts import build_nhl_weekly_model_evaluation as wk  # noqa: E402
from backend.nhl.scripts import report_nhl_sog_points_price_view as pv  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/points_team_goal_share/2026-12-11"
PROD_HOLDOUT = ROOT / "artifacts/analysis/nhl/points_hgb_pp_corrected_refit/production_2026-11-16_utah_2024/frozen_holdout_predictions_2025.csv"
LIVE_END = "2026-12-10"
LINES = (0.5, 1.5, 2.5)
DEFAULTS = dict(HL=60.0, C=0.7, K_Q=8.0, GAMMA=0.5, K_T=30.0, K_L=300.0)
GRID = dict(HL=[30.0, 60.0, 120.0, 240.0], C=[0.5, 0.8, 1.0], K_Q=[8.0, 16.0, 32.0, 64.0], GAMMA=[0.0, 0.5, 1.0],
            K_T=[15.0, 30.0, 60.0])   # widened 2026-12-11 after K_Q stopped at the old edge (16)


def load() -> pd.DataFrame:
    """All history through 2026-12-10 (the research window): latest capture's skater logs, every slate's home flags,
    every roster observation's positions."""
    logs = sorted(pc.CAPTURE_ROOT.rglob("source_input_02_official_skater_logs.csv"))[-1]
    home = {}
    for f in pc.CAPTURE_ROOT.rglob("source_input_00_canonical_slate.csv"):
        s = pd.read_csv(f, usecols=lambda c: c in ("game_id", "home_team_id"))
        if "home_team_id" in s:
            home.update({g: t for g, t in s.drop_duplicates("game_id").itertuples(index=False) if g not in home})
    return core.load_history("2026-12-11", logs, home, core.positions())


def logloss(mu, y, line):
    p = poisson.sf(int(line), np.asarray(mu, float)).clip(1e-6, 1 - 1e-6)
    o = (np.asarray(y) > line).astype(float)
    return -(o * np.log(p) + (1 - o) * np.log(1 - p))


def p_over(t: pd.DataFrame, arm: str, line: float) -> np.ndarray:
    """P(points > line) for an arm: its own per-line column ``<arm>@<line>`` when it has one, else Poisson of its mean."""
    col = f"{arm}@{line}"
    return t[col].to_numpy(float) if col in t else poisson.sf(int(line), t[arm].to_numpy(float))


def ll_p(t: pd.DataFrame, arm: str, line: float) -> np.ndarray:
    p = p_over(t, arm, line).clip(1e-6, 1 - 1e-6)
    o = (t.points.to_numpy() > line).astype(float)
    return -(o * np.log(p) + (1 - o) * np.log(1 - p))


def predict(pg, prm, lam_cache):
    key = (prm["K_T"], prm["K_L"])
    if key not in lam_cache:
        lam_cache[key] = team_lambda(pg, prm["K_T"], prm["K_L"])
    return lam_cache[key] * player_share(pg, prm["HL"], prm["C"], prm["K_Q"], prm["GAMMA"])


def tune(pg) -> tuple[dict, pd.DataFrame]:
    """One parameter at a time, three passes, on 2024-25 rows only (log loss at 0.5 and 1.5)."""
    lam_cache, rows, prm = {}, [], dict(DEFAULTS)
    m = (pg.season == 2024).to_numpy()
    def score(p):
        mu = predict(pg, p, lam_cache)[m]
        return float(logloss(mu, pg.points[m], 0.5).mean() + logloss(mu, pg.points[m], 1.5).mean())
    for _ in range(2):
        for k, vals in GRID.items():
            res = {v: score({**prm, k: v}) for v in vals}
            rows += [{"param": k, "value": v, "loss": s} for v, s in res.items()]
            prm[k] = min(res, key=res.get)
    return prm, pd.DataFrame(rows)


def latest_capture_preds() -> pd.DataFrame:
    """2f0824cf (the capture model) per slate: the last EARLY capture before 22:00 UTC (same rule as the SOG checks)."""
    best = {}
    for f in pc.CAPTURE_ROOT.rglob("predictions.csv"):
        m = re.search(r"slate_date=(\d{4}-\d{2}-\d{2}).*captured_at=(\d{8}T\d{2})", str(f))
        if m and "phase=EARLY" in str(f) and int(m[2][-2:]) < 22:
            best[m[1]] = max(best.get(m[1], ""), str(f))
    return pd.concat(pd.read_csv(f, usecols=["game_id", "player_id", "expected_points"]) for f in best.values()) \
        .drop_duplicates(["game_id", "player_id"], keep="last")


def arm_preds(arm: str) -> pd.DataFrame:
    fs = sorted(glob.glob(str(pc.OUTPUT_ROOT / f"**/arm={arm}/predictions.csv"), recursive=True))
    best = {}
    for f in fs:
        m = re.search(r"slate_date=(\d{4}-\d{2}-\d{2}).*run_id=nhldaily_(\d{8}T\d{2})", f)
        if m and int(m[2][-2:]) < 22:
            best[m[1]] = max(best.get(m[1], ""), f)
    return pd.concat(pd.read_csv(f, usecols=["game_id", "player_id", "expected_points"]) for f in best.values()) \
        .drop_duplicates(["game_id", "player_id"], keep="last")


def compare(t: pd.DataFrame, arms: list[str], name: str) -> list[str]:
    lines = [f"\n## {name}: {t.date.nunique()} slates, {len(t)} player-games",
             "Log loss (lower is better); difference vs " + arms[1] + " x1000 with slate-clustered SE"]
    for line in LINES:
        base = ll_p(t, arms[1], line)
        cells = [f"{a} {ll_p(t, a, line).mean():.4f}" for a in arms]
        dd = pd.Series(ll_p(t, arms[0], line) - base).groupby(t.date.to_numpy()).mean()
        cells.append(f"| {arms[0]} - {arms[1]}: {dd.mean() * 1000:+.2f} (SE {dd.std() / np.sqrt(len(dd)) * 1000:.2f}), better on {int((dd < 0).sum())}/{len(dd)} slates")
        lines.append(f"- {line}: " + "  ".join(cells))
    arms = [a for a in arms if a in t]   # per-line arms have no expected points: level tables skip them
    if not arms:
        return lines
    t = t.assign(month=t.date.str[:7])
    g = t.groupby("month")
    lines.append("\nActual / predicted points by month")
    lines.append(pd.DataFrame({"n": g.size(), **{a: g.points.sum() / g[a].sum() for a in arms}}).round(3).to_string())
    q = pd.qcut(t[arms[0]], 5)
    g = t.groupby(q, observed=True)
    lines.append(f"\nActual / predicted by {arms[0]} expected-points quintile")
    lines.append(pd.DataFrame({"n": g.size(), **{a: g.points.sum() / g[a].sum() for a in arms}}).round(3).to_string())
    return lines


def market(t: pd.DataFrame, arms: list[str]) -> tuple[list[str], pd.DataFrame]:
    loaded = []
    def load_candidates():
        if not loaded:
            loaded.append(two_sided_lines.candidate_export.load_candidates(wk.OPERATIONAL)[0])
        return loaded[0]
    parts = []
    for d in sorted(t.date.unique()):
        try:
            parts.append(pv._cached_prices(d, load_candidates).assign(date=d))
        except Exception as error:  # a slate without cached prices is reported, not fatal
            print(f"no prices {d}: {type(error).__name__}")
    prices = pd.concat(parts)
    prices = prices[prices.lane.eq("points")]
    out, ll = [], []
    for scope, label in (("all_books", "all books"), ("my_books", "four books")):
        pr = prices[prices.price_scope.eq(scope)].pivot_table(index=["game_id", "player_id", "line"], columns="quote_side",
                                                              values="decimal_price", aggfunc="max").reset_index()
        for line in LINES:
            x = t.merge(pr[pr.line.eq(line)], on=["game_id", "player_id"])
            two = x.dropna(subset=["OVER", "UNDER"])
            if len(two):
                po, pu = 1 / two.OVER, 1 / two.UNDER
                mk = (po / (po + pu)).clip(1e-6, 1 - 1e-6)
                o = (two.points > line).astype(float)
                row = {"books": label, "line": line, "n": len(two), "market": float(-(o * np.log(mk) + (1 - o) * np.log(1 - mk)).mean())}
                row.update({a: float(ll_p(two, a, line).mean()) for a in arms})
                ll.append(row)
            for a in arms:
                po_ = p_over(x, a, line)
                for side, p, price, win in (("Over", po_, x.OVER, x.points > line), ("Under", 1 - po_, x.UNDER, x.points <= line)):
                    ev = p * price - 1
                    for band, lo, hi in (("0..10", 0, .10), ("10..20", .10, .20), ("20%+", .20, 9), ("0%+", 0, 9)):
                        m = price.gt(1) & (ev > lo) & (ev <= hi)
                        if m.sum():
                            out.append({"books": label, "line": line, "side": side, "band": band, "arm": a, "plays": int(m.sum()),
                                        "won": float(win[m].mean()), "profit": float(np.where(win[m], price[m] - 1, -1).sum())})
    o = pd.DataFrame(out)
    o["roi"] = o.profit / o.plays
    lines = ["\n## Against the market (best price before the prediction; two-sided log loss where both sides priced)",
             pd.DataFrame(ll).round(4).to_string(index=False)]
    for band in ("0%+", "0..10", "10..20", "20%+"):
        s = o[o.band.eq(band)]
        tab = s.pivot_table(index=["books", "line", "side"], columns="arm", values="roi").reindex(columns=arms)
        n = s.pivot_table(index=["books", "line", "side"], columns="arm", values="plays").reindex(columns=arms)
        lines += [f"\nROI, model's side, EV {band} (plays)",
                  ((tab * 100).round(1).astype(str) + "% (" + n.astype("Int64").astype(str) + ")").to_string()]
    tot = o[o.band.eq("0%+")].groupby(["books", "arm"])[["profit", "plays"]].sum()
    lines += ["\nAll Points lines, EV 0%+: ROI % (plays)",
              ((tot.profit / tot.plays * 100).round(2).astype(str) + " (" + tot.plays.astype(str) + ")").unstack(0).reindex(arms).to_string()]
    return lines, o


ALPHAS = [0.0, 0.25, 0.5, 0.75, 1.0]


def choose_alpha(h: pd.DataFrame, hgb: str) -> tuple[float, list[str]]:
    """Alpha with the lowest log loss summed over 1.5 and 2.5 on the 2025-26 holdout (all three lines shown)."""
    rows = []
    for a in ALPHAS:
        mu = combined(h, hgb, a)
        rows.append({"alpha": a, **{f"ll_{l}": float(logloss(mu, h.points, l).mean()) for l in LINES}})
    d = pd.DataFrame(rows)
    d["target"] = d["ll_1.5"] + d["ll_2.5"]
    return float(d.loc[d.target.idxmin(), "alpha"]), ["\nAlpha choice on the 2025-26 holdout (log loss):", d.round(5).to_string(index=False)]


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    pg = load()
    print("rows by season", pg.groupby("season").size().to_dict(), "positions", pg.pos.value_counts().to_dict())
    prm, tuning = tune(pg)
    tuning.to_csv(OUT / "tuning_2024.csv", index=False)
    print("frozen parameters", prm)
    pg["TGS"] = predict(pg, prm, {})
    pg["lambda_team"] = team_lambda(pg, prm["K_T"], prm["K_L"])
    report = ["# Points: team goals x involvement share (research)", "",
              f"Frozen parameters (chosen on 2024-25 only): {prm}", "",
              "Team goals check (expected vs actual per team-game, by season): " + json.dumps(
                  pg.drop_duplicates(["game_id", "team_id"]).groupby("season").apply(
                      lambda x: round(float(x.team_goals.sum() / x.lambda_team.sum()), 3), include_groups=False).to_dict())]
    # 2025-26 holdout vs production 2f0824cf
    prod = pd.read_csv(PROD_HOLDOUT).rename(columns={"expected_points": "PROD_2f0824cf"})
    h = pg[pg.season == 2025].merge(prod, on=["game_id", "player_id"])
    report += compare(h, ["TGS", "PROD_2f0824cf"], "2025-26 holdout vs production 2f0824cf")
    # live 2026-27
    live = pg[(pg.season == 2026) & (pg.date >= "2026-10-07") & (pg.date <= LIVE_END)]
    live = live.merge(latest_capture_preds().rename(columns={"expected_points": "CAP_2f0824cf"}), on=["game_id", "player_id"])
    report += compare(live, ["TGS", "CAP_2f0824cf"], "2026-27 live vs the capture model 2f0824cf")
    shadow = live.merge(arm_preds(pc.MRL_ARM).rename(columns={"expected_points": "MRL"}), on=["game_id", "player_id"]) \
        .merge(arm_preds(pm.ARM).rename(columns={"expected_points": "MATCHUP_SEASON"}), on=["game_id", "player_id"])
    report += compare(shadow, ["TGS", "MATCHUP_SEASON", "MRL", "CAP_2f0824cf"], "2026-27 from 11-16 vs MATCHUP_SEASON, MRL, 2f0824cf")
    lines, roi = market(shadow, ["TGS", "MATCHUP_SEASON", "MRL", "CAP_2f0824cf"])
    report += ["\n# Market, 11-16..12-10"] + lines
    lines, roi_all = market(live, ["TGS", "CAP_2f0824cf"])
    report += ["\n# Market, 10-07..12-10 (TGS vs 2f0824cf)"] + lines
    # combined: HGB shares x TGS team level
    h["CMB_2f"] = combined(h, "PROD_2f0824cf")
    live["CMB_2f"] = combined(live, "CAP_2f0824cf")
    for col, src in (("CMB_MS", "MATCHUP_SEASON"), ("CMB_MRL", "MRL"), ("CMB_2f", "CAP_2f0824cf")):
        shadow[col] = combined(shadow, src)
    report += ["\n# Combined: HGB shares within the team x TGS team points"]
    report += compare(h, ["CMB_2f", "PROD_2f0824cf", "TGS"], "2025-26 holdout, combined on 2f0824cf")
    report += compare(live, ["CMB_2f", "CAP_2f0824cf", "TGS"], "2026-27 live, combined on 2f0824cf")
    arms = ["CMB_MS", "MATCHUP_SEASON", "CMB_MRL", "MRL", "CMB_2f", "CAP_2f0824cf", "TGS"]
    report += compare(shadow, arms, "2026-27 from 11-16, combined on MATCHUP_SEASON")
    report += compare(shadow, ["CMB_MRL", "MRL"], "2026-27 from 11-16, combined on MRL")
    lines, roi_c = market(shadow, arms)
    report += ["\n# Market, combined, 11-16..12-10"] + lines
    lines, roi_c_all = market(live, ["CMB_2f", "CAP_2f0824cf", "TGS"])
    report += ["\n# Market, combined, 10-07..12-10"] + lines
    # team-spread fix for 1.5 and 2.5: alpha chosen on 2025-26, tested on 2026-27
    alpha, lines = choose_alpha(h, "PROD_2f0824cf")
    report += ["\n# Team-spread fix (alpha chosen on 2025-26 at 1.5 + 2.5)"] + lines + [f"\nChosen alpha: {alpha}"]
    h["FIX_2f"] = combined(h, "PROD_2f0824cf", alpha)
    shadow["FIX_MS"] = combined(shadow, "MATCHUP_SEASON", alpha)
    grid = []
    for a in ALPHAS:
        mu = combined(shadow, "MATCHUP_SEASON", a)
        grid.append({"alpha": a, **{f"ll_{l}": float(logloss(mu, shadow.points, l).mean()) for l in LINES}})
    report += ["\nSame grid on 11-16..12-10 (shown, not used to choose):", pd.DataFrame(grid).round(5).to_string(index=False)]
    report += compare(h, ["FIX_2f", "PROD_2f0824cf", "CMB_2f"], "2025-26 holdout, fixed (tuning window)")
    fix_arms = ["FIX_MS", "MATCHUP_SEASON", "CMB_MS"]
    report += compare(shadow, fix_arms, "2026-27 from 11-16, fixed on MATCHUP_SEASON")
    for name, cols in (("FIX_MS", "FIX_MS"), ("MATCHUP_SEASON", "MATCHUP_SEASON"), ("CMB_MS", "CMB_MS")):
        b_ = pd.cut(shadow[cols], [0, .3, .5, .8, 1.1, 9])
        g = shadow.groupby(b_, observed=True)
        tab = pd.DataFrame({"n": g.size(), "act/pred": g.points.sum() / g[cols].sum(),
                            **{f">{l} act": g.points.apply(lambda x, l=l: (x > l).mean()) for l in (1.5, 2.5)},
                            **{f">{l} pred": g[cols].apply(lambda x, l=l: poisson.sf(int(l), x).mean()) for l in (1.5, 2.5)}})
        report += [f"\nBy expected points, {name}", tab.round(3).to_string()]
    lines, roi_f = market(shadow, fix_arms)
    report += ["\n# Market, fixed, 11-16..12-10"] + lines
    roi_f.to_csv(OUT / "roi_fixed_from_1116.csv", index=False)
    roi_c.to_csv(OUT / "roi_combined_from_1116.csv", index=False)
    roi_c_all.to_csv(OUT / "roi_combined_from_1007.csv", index=False)
    roi.to_csv(OUT / "roi_from_1116.csv", index=False)
    roi_all.to_csv(OUT / "roi_from_1007.csv", index=False)
    shadow.to_csv(OUT / "live_rows_from_1116.csv", index=False)
    (OUT / "report.md").write_text("\n".join(report) + "\n")
    print("\n".join(report))
    print(f"NHL_POINTS_TEAM_GOAL_SHARE={OUT / 'report.md'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
