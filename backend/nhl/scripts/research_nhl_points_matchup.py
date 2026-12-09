#!/usr/bin/env python3
"""Research: matchup-first Points (operator 2026-12-08, ANA@OTT: "the model evaluates hockey"; "Yes, build it").

Production Points (TOTALS_PPU_3S_MRL) has no opponent goals-allowed input. Scoring bends with the opponent's defense
(every team, 2023-24..2026-27); production bends about a third as much (+0.53 vs +1.67 team points stingy to leaky,
11-16..12-07). This measures the real bend from three full seasons and adds the missing part to production.

1. Opponent defense, known before the game: goals allowed per game this season to date blended with DEF_K games of its
   previous season (league level for 2023-24); factor F = rating / mean rating of all teams that day.
2. True bend: Poisson GLM on 2023-24..2025-26 player-games, points ~ offset(log baseline) + beta x log F, by role (last-10
   TOI). Baseline = season-to-date points per game blended with BASE_K games of the player's previous season (role
   average when none). Per season, to see whether it repeats.
3. Production's own bend: within-player slope of log expected points on log F over the graded slates (predictions only).
4. Arm MATCHUP = production x F ** (beta_true - beta_model) by role; MATCHUP_FULL = production x F ** beta_true.
5. Grade (operator order): does each model reproduce team points by opponent defense; then log loss; then ROI by week
   (four books, market lines).

Team games come from the NHL schedule API (cached by tmp/roi/team_matchup_swing.py); research only, nothing applied.

    ./bin/python backend/nhl/scripts/research_nhl_points_matchup.py --end 2026-12-07
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import requests
from scipy.optimize import minimize
from scipy.stats import poisson

warnings.filterwarnings("ignore")
ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import points_candidate_shadows as shadow  # noqa: E402
from backend.nhl import two_sided_lines  # noqa: E402
from backend.nhl.scripts import build_nhl_weekly_model_evaluation as weekly  # noqa: E402
from backend.nhl.scripts.report_nhl_sog_points_price_view import _cached_prices  # noqa: E402

DEF_K, BASE_K = 40, 20                         # fixed before grading
ARM = "TOTALS_PPU_3S_MRL"
HISTORY = ROOT / "artifacts/analysis/nhl/points_official_outcome_restoration/2026-10-09/restored_v3/validation_input_2023_2025.csv.gz"
TEAM_GAMES = ROOT / "tmp/roi/team_games_2023_2026.csv"
RETRO = ROOT / "artifacts/analysis/nhl/points_candidate_shadows_retro_2026-12-06"
POSTGAME = ROOT / "artifacts/operational/nhl/postgame_reconciliation"
OUT = ROOT / "artifacts/analysis/nhl/points_matchup_2026-12-08"
KEYS = ["game_id", "player_id"]
SEASONS = {2023: "20232024", 2024: "20242025", 2025: "20252026", 2026: "20262027"}
ROLES = [(-np.inf, 14.0, "depth (<14 min)"), (14.0, 18.0, "middle (14-18)"), (18.0, np.inf, "top (18+ min)")]


def role_of(toi: pd.Series) -> pd.Series:
    out = pd.Series("middle (14-18)", index=toi.index)
    for lo, hi, name in ROLES:
        out[(toi >= lo) & (toi < hi)] = name
    return out


def defense_ratings() -> pd.DataFrame:
    """Rating per (season, team, date) from games strictly before the date."""
    g = pd.read_csv(TEAM_GAMES, dtype={"season": str}).drop_duplicates(["date", "team", "opp"])
    allowed = g.rename(columns={"opp": "def", "gf": "ga"})[["season", "date", "def", "ga"]]
    prev_rate = allowed.groupby(["season", "def"]).ga.mean()
    order = sorted(allowed.season.unique())
    out = []
    for s in order:
        a = allowed[allowed.season == s]
        prior = prev_rate.get(order[order.index(s) - 1]) if order.index(s) else None
        lg = a.ga.mean()
        for day in sorted(set(a.date) | ({pd.Timestamp.today().strftime("%Y-%m-%d")} if s == order[-1] else set())):
            b = a[a.date < day].groupby("def").ga.agg(["sum", "size"])
            teams = set(a["def"])
            for t in teams:
                last = prior.get(t, lg) if prior is not None else lg
                n, tot = (b.loc[t, "size"], b.loc[t, "sum"]) if t in b.index else (0, 0.0)
                out.append((s, day, t, (tot + DEF_K * last) / (n + DEF_K)))
    r = pd.DataFrame(out, columns=["season", "date", "team", "rating"])
    r["factor"] = r.rating / r.groupby(["season", "date"]).rating.transform("mean")
    return r


def team_ids() -> dict:
    data = requests.get("https://api.nhle.com/stats/rest/en/team", timeout=30).json()["data"]
    return {int(t["id"]): t["triCode"] for t in data}


def opponents(frame: pd.DataFrame) -> pd.Series:
    teams = frame.groupby("game_id").team_id.unique()
    pair = {(gid, t[0]): t[1] for gid, t in teams.items() if len(t) == 2} | {(gid, t[1]): t[0] for gid, t in teams.items() if len(t) == 2}
    return pd.Series([pair.get((g, t)) for g, t in zip(frame.game_id, frame.team_id)], index=frame.index)


def history_frame(ratings: pd.DataFrame, ids: dict) -> pd.DataFrame:
    h = pd.read_csv(HISTORY, usecols=["player_id", "game_id", "game_date", "canonical_season", "team_id", "realized_points",
                                      "current_season_points_prior", "current_season_games_prior", "mean_toi_last10"], low_memory=False)
    h["opp_id"] = opponents(h)
    h = h.dropna(subset=["opp_id"])
    h["season"] = h.canonical_season.map(SEASONS)
    h["opp"] = h.opp_id.astype(int).map(ids)
    h["date"] = pd.to_datetime(h.game_date).dt.strftime("%Y-%m-%d")
    h = h.merge(ratings.rename(columns={"team": "opp"}), on=["season", "date", "opp"], how="inner")
    h["role"] = role_of(h.mean_toi_last10.fillna(15.0))
    season_rate = h.groupby(["canonical_season", "player_id"]).agg(p=("realized_points", "sum"), n=("realized_points", "size"))
    prev = season_rate.p / season_rate.n
    prev.index = pd.MultiIndex.from_arrays([prev.index.get_level_values(0) + 1, prev.index.get_level_values(1)])
    h["prev_rate"] = [prev.get((s, p), np.nan) for s, p in zip(h.canonical_season, h.player_id)]
    role_avg = h.groupby(["canonical_season", "role"]).realized_points.transform("mean")
    h["prev_rate"] = h.prev_rate.fillna(role_avg)
    h["baseline"] = ((h.current_season_points_prior.fillna(0) + BASE_K * h.prev_rate)
                     / (h.current_season_games_prior.fillna(0) + BASE_K)).clip(lower=0.02)
    return h


def season_frame(ratings: pd.DataFrame, ids: dict, hist: pd.DataFrame) -> pd.DataFrame:
    """2026-27 player-games from the daily reconciliations, with the same baseline, role and opponent factor."""
    parts = []
    for d in sorted(p.name for p in POSTGAME.iterdir() if p.name >= "2026-10-01"):
        fs = sorted((POSTGAME / d).glob("*/canonical_skater_outcomes.csv"))
        if fs:
            o = pd.read_csv(fs[-1])
            parts.append(o[o.participation_state.astype(str).str.upper().str.startswith("PARTICIPA")])
    s = pd.concat(parts, ignore_index=True).drop_duplicates(KEYS, keep="last")
    s["date"] = s.slate_date.astype(str)
    s["opp_id"] = opponents(s)
    s = s.dropna(subset=["opp_id"])
    s["opp"] = s.opp_id.astype(int).map(ids)
    s = s.merge(ratings[ratings.season == "20262027"].rename(columns={"team": "opp"})[["date", "opp", "factor"]], on=["date", "opp"])
    s = s.sort_values(["player_id", "date"])
    mins = s.toi.astype(str).str.split(":", expand=True).astype(float)
    s["toi_min"] = mins[0] + mins[1] / 60
    g = s.groupby("player_id")
    s["toi10"] = g.toi_min.transform(lambda v: v.shift().rolling(10, min_periods=1).mean())
    s["pts_prior"] = g.official_points.cumsum() - s.official_points
    s["games_prior"] = g.cumcount()
    s["role"] = role_of(s.toi10.fillna(15.0))
    prev = hist[hist.canonical_season == 2025].groupby("player_id").realized_points.mean()
    role_avg = s.groupby("role").official_points.transform("mean")
    s["prev_rate"] = s.player_id.map(prev).fillna(role_avg)
    s["baseline"] = ((s.pts_prior + BASE_K * s.prev_rate) / (s.games_prior + BASE_K)).clip(lower=0.02)
    s["realized_points"] = s.official_points
    s["logf"] = np.log(s.factor)
    return s


def fit_beta(y: np.ndarray, base: np.ndarray, logf: np.ndarray) -> tuple[float, float, float]:
    """Poisson y ~ base * exp(a + b log F); returns b, its SE (Hessian), a."""
    def nll(w):
        mu = base * np.exp(w[0] + w[1] * logf)
        return float(np.sum(mu - y * np.log(mu)))
    w = minimize(nll, [0.0, 0.0], method="BFGS").x
    mu = base * np.exp(w[0] + w[1] * logf)
    X = np.column_stack([np.ones_like(logf), logf])
    cov = np.linalg.inv((X * mu[:, None]).T @ X)
    return float(w[1]), float(np.sqrt(cov[1, 1])), float(w[0])


stamp = lambda c: pd.Timestamp(re.search(r"captured_at=(\d{8}T\d{6})", str(c)).group(1), tz="UTC")  # noqa: E731


def live_slate(day: str) -> pd.DataFrame:
    caps = shadow.captures_for(day)
    if not caps:
        return pd.DataFrame()
    first = pd.to_datetime(pd.read_csv(caps[0] / "features.csv").game_start_utc, utc=True).min()
    pred = None
    for root in (RETRO, shadow.OUTPUT_ROOT):
        ok = [c for c in caps if stamp(c) < first and (shadow.output_dir(c, ARM, root) / "predictions.csv").is_file()]
        if ok:
            pred = pd.read_csv(shadow.output_dir(max(ok, key=stamp), ARM, root) / "predictions.csv")[KEYS + ["expected_points", "toi_hl10"]]
            break
    files = sorted((POSTGAME / day).glob("*/canonical_skater_outcomes.csv"))
    if pred is None or not files:
        return pd.DataFrame()
    o = pd.read_csv(files[-1])
    o = o[o.participation_state.astype(str).str.upper().str.startswith("PARTICIPA")]
    f = pred.merge(o[KEYS + ["team_id", "official_points"]], on=KEYS)
    f["opp_id"] = opponents(f)
    return f.dropna(subset=["opp_id"]).assign(slate_date=day)


def ll(p, y):
    p = np.clip(p, 1e-6, 1 - 1e-6)
    return -(y * np.log(p) + (1 - y) * np.log(1 - p))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--start", default="2026-11-16")
    ap.add_argument("--end", default="2026-12-07")
    args = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    report: list[str] = []
    say = lambda s="": (print(s), report.append(s))  # noqa: E731

    ratings, ids = defense_ratings(), team_ids()
    h = history_frame(ratings, ids)
    h["logf"] = np.log(h.factor)
    say(f"# Matchup-first Points ({args.start}..{args.end}); DEF_K {DEF_K}, BASE_K {BASE_K}")
    say(f"\nHistory player-games with a pregame opponent rating: {len(h):,} (2023-24..2025-26)")
    say("\n## True bend: points ~ baseline x F^beta (F = opponent goals-allowed rating over league)")
    say("| Role | 2023-24 | 2024-25 | 2025-26 | All three |")
    say("|---|---:|---:|---:|---:|")
    beta = {}
    for role in [r[2] for r in ROLES] + ["all"]:
        x = h if role == "all" else h[h.role == role]
        cells = []
        for s in (2023, 2024, 2025):
            y = x[x.canonical_season == s]
            b, se, _ = fit_beta(y.realized_points.to_numpy(float), y.baseline.to_numpy(), y.logf.to_numpy())
            cells.append(f"{b:.2f} ± {se:.2f}")
        b, se, _ = fit_beta(x.realized_points.to_numpy(float), x.baseline.to_numpy(), x.logf.to_numpy())
        beta[role] = b
        say(f"| {role} | " + " | ".join(cells) + f" | **{b:.2f} ± {se:.2f}** |")

    # history check: does baseline x F^beta reproduce team points by defense?
    h["with_f"] = h.baseline * h.factor ** h.role.map(beta)
    tg = h.groupby(["game_id", "team_id"]).agg(actual=("realized_points", "sum"), baseline=("baseline", "sum"),
                                                with_f=("with_f", "sum"), factor=("factor", "first")).reset_index()
    tg["tier"] = pd.qcut(tg.factor, 3, labels=["stingy", "middle", "leaky"])
    t = tg.groupby("tier", observed=True)[["baseline", "with_f", "actual"]].mean()
    say("\n## History check, team points by opponent defense (2023-24..2025-26)")
    say("| Defense | Team-games | Season-rate baseline | Baseline x F^beta | Actual |")
    say("|---|---:|---:|---:|---:|")
    for k, r in t.iterrows():
        say(f"| {k} | {int((tg.tier == k).sum())} | {r.baseline:.2f} | {r.with_f:.2f} | {r.actual:.2f} |")

    # live slates
    days = pd.date_range(args.start, args.end).strftime("%Y-%m-%d")
    f = pd.concat([s for d in days if len(s := live_slate(d))], ignore_index=True)
    f["opp"] = f.opp_id.astype(int).map(ids)
    f = f.merge(ratings[ratings.season == "20262027"].rename(columns={"team": "opp", "date": "slate_date"})[["slate_date", "opp", "factor"]],
                on=["slate_date", "opp"], how="left").dropna(subset=["factor"])
    f["role"] = role_of(f.toi_hl10.fillna(15.0))
    f["logf"] = np.log(f.factor)
    lp = np.log(f.expected_points.clip(lower=1e-4))
    dm = lambda v: v - v.groupby(f.player_id).transform("mean")  # noqa: E731
    beta_model = {}
    for role in [r[2] for r in ROLES]:
        m = f.role == role
        x, y = dm(f.logf)[m], dm(lp)[m]
        beta_model[role] = float((x * y).sum() / (x * x).sum())
    say("\n## Production's own bend (within player, predictions only) vs the true bend")
    say("| Role | Production | True | Added |")
    say("|---|---:|---:|---:|")
    for role in beta_model:
        say(f"| {role} | {beta_model[role]:.2f} | {beta[role]:.2f} | {beta[role] - beta_model[role]:+.2f} |")
    f["PRODUCTION"] = f.expected_points
    f["MATCHUP"] = f.expected_points * f.factor ** (f.role.map(beta) - f.role.map(beta_model))
    f["MATCHUP_FULL"] = f.expected_points * f.factor ** f.role.map(beta)

    # this season's bend, walk-forward: beta fitted on 2026-27 player-games before each slate, shrunk toward the
    # three-season value with the spread seen between seasons as the prior's width
    s26 = season_frame(ratings, ids, h)
    seas = [fit_beta(*(lambda y: (y.realized_points.to_numpy(float), y.baseline.to_numpy(), y.logf.to_numpy()))(h[h.canonical_season == s]))[0]
            for s in (2023, 2024, 2025)]
    prior_mu, prior_sd = beta["all"], float(np.std(seas, ddof=1))
    xa, ya = dm(f.logf), dm(lp)
    b_model_all = float((xa * ya).sum() / (xa * xa).sum())
    post = {}
    for d in sorted(f.slate_date.unique()):
        y = s26[s26.date < d]
        b, se, _ = fit_beta(y.realized_points.to_numpy(float), y.baseline.to_numpy(), y.logf.to_numpy())
        w = (1 / se ** 2) / (1 / se ** 2 + 1 / prior_sd ** 2)
        post[d] = (w * b + (1 - w) * prior_mu, b, se)
    f["beta_season"] = f.slate_date.map({d: v[0] for d, v in post.items()})
    f["MATCHUP_SEASON"] = f.expected_points * f.factor ** (f.beta_season - b_model_all)
    first, last = post[min(post)], post[max(post)]
    say(f"\nThis season's bend (2026-27 player-games before the slate): first slate {first[1]:.2f} ± {first[2]:.2f} -> used "
        f"{first[0]:.2f}; last slate {last[1]:.2f} ± {last[2]:.2f} -> used {last[0]:.2f}. Prior {prior_mu:.2f} (seasons "
        + ", ".join(f"{v:.2f}" for v in seas) + f", spread {prior_sd:.2f}); production's own bend, all roles {b_model_all:.2f}.")
    models = ["PRODUCTION", "MATCHUP", "MATCHUP_FULL", "MATCHUP_SEASON"]
    say(f"\nLive: {f.slate_date.nunique()} slates {f.slate_date.min()}..{f.slate_date.max()}, {len(f):,} player-games; "
        f"factor range {f.factor.min():.2f}..{f.factor.max():.2f}")

    tg = f.groupby(["slate_date", "game_id", "team_id"]).agg(actual=("official_points", "sum"), factor=("factor", "first"),
                                                             **{m: (m, "sum") for m in models}).reset_index()
    tg["tier"] = pd.qcut(tg.factor, 3, labels=["stingy", "middle", "leaky"])
    t = tg.groupby("tier", observed=True)[models + ["actual"]].mean()
    say("\n## Gate 1: team points by opponent defense, live (does the model bend like hockey?)")
    say("| Defense | Team-games | " + " | ".join(models) + " | Actual |")
    say("|---|---:|" + "---:|" * (len(models) + 1))
    for k, r in t.iterrows():
        say(f"| {k} | {int((tg.tier == k).sum())} | " + " | ".join(f"{r[m]:.2f}" for m in models) + f" | {r.actual:.2f} |")
    say("| swing leaky - stingy | | " + " | ".join(f"{t[m].iloc[-1] - t[m].iloc[0]:+.2f}" for m in models)
        + f" | {t.actual.iloc[-1] - t.actual.iloc[0]:+.2f} |")

    f["tier"] = f.merge(tg[["slate_date", "game_id", "team_id", "tier"]], on=["slate_date", "game_id", "team_id"], how="left").tier.values
    ordered = sorted(f.slate_date.unique())
    say("\n## Gate 2: log loss x1000 vs production (negative = better), all player-games")
    for line in (0.5, 1.5, 2.5):
        y = (f.official_points > line).to_numpy(float)
        base = ll(poisson.sf(int(line), f.PRODUCTION), y)
        say(f"- {line}: production {base.mean():.4f}")
        for m in models[1:]:
            d = ll(poisson.sf(int(line), f[m]), y) - base
            by = pd.Series(d).groupby(f.slate_date.to_numpy()).sum()
            se = np.sqrt(len(by)) * by.std(ddof=1) / len(d)
            tiers = " / ".join(f"{k} {1e3 * d[(f.tier == k).to_numpy()].mean():+.2f}" for k in ("stingy", "middle", "leaky"))
            say(f"  - {m}: {1e3 * d.mean():+.2f} (SE {1e3 * se:.2f}); {tiers}")

    loaded: list = []
    def lc():
        if not loaded:
            loaded.append(two_sided_lines.candidate_export.load_candidates(weekly.OPERATIONAL)[0])
        return loaded[0]
    rows = []
    for line in (0.5, 1.5):
        y = (f.official_points > line).to_numpy(int)
        for m in models:
            rows.append(pd.DataFrame({"slate_date": f.slate_date, "game_id": f.game_id, "player_id": f.player_id, "line": line,
                                      "model": m, "p": poisson.sf(int(line), f[m]), "y": y, "tier": f.tier.astype(str)}))
    pred = pd.concat(rows, ignore_index=True)
    priced = []
    for d in ordered:
        prices = _cached_prices(d, lc)
        books = weekly._cached_market_books(d, lc).get("points") or []
        x = pred[pred.slate_date.eq(d)]
        for side in ("OVER", "UNDER"):
            r = x.assign(lane="points", selected_side=side)
            r["win"] = (r.y == 1) if side == "OVER" else (r.y == 0)
            r["ps"] = r.p if side == "OVER" else 1 - r.p
            r["four"] = weekly.attach_prices(r, prices).to_numpy()
            r["market_books"] = weekly.market_books(r, books).to_numpy()
            priced.append(r)
    priced = pd.concat(priced, ignore_index=True)
    priced = priced[priced.market_books.ge(2) & priced.four.gt(1)]
    priced["ev"] = priced.ps * priced.four - 1
    priced["week"] = pd.cut(pd.to_datetime(priced.slate_date), pd.to_datetime(["2026-11-15", "2026-11-22", "2026-11-29", "2026-12-31"]),
                            labels=["wk 11-16", "wk 11-23", "wk 11-30"]).astype(str)
    def roi(d):
        d = d[(d.ev >= 0) & (d.ev < 0.3)]
        if d.empty:
            return "–"
        pr = np.where(d.win, d.four - 1, -1.0)
        return f"{100 * pr.mean():+.1f} ({len(pr)})"
    for line in (0.5, 1.5):
        say(f"\n## Gate 3: Points {line} ROI % (bets), EV 0-30, four books, market lines")
        say("| Model | Side | All | wk 11-16 | wk 11-23 | wk 11-30 | vs stingy | middle | vs leaky |")
        say("|---|---|---:|---:|---:|---:|---:|---:|---:|")
        for m in models:
            for side in ("OVER", "UNDER"):
                d = priced[priced.line.eq(line) & priced.model.eq(m) & priced.selected_side.eq(side)]
                say(f"| {m} | {side.title()} | {roi(d)} | " + " | ".join(roi(d[d.week.eq(w)]) for w in ("wk 11-16", "wk 11-23", "wk 11-30"))
                    + " | " + " | ".join(roi(d[d.tier.eq(k)]) for k in ("stingy", "middle", "leaky")) + " |")
    (OUT / "report.md").write_text("\n".join(report) + "\n")
    (OUT / "summary.json").write_text(json.dumps({"beta_true": beta, "beta_model": beta_model, "def_k": DEF_K, "base_k": BASE_K,
                                                  "slates": ordered, "player_games": int(len(f))}, indent=1) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
