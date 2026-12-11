#!/usr/bin/env python3
"""Grade the SOG candidate shadow arms against production V2 and the market (NHL Backlog P2.60).

Per slate: the last daily run before the first puck drop that has arm predictions; V2 (production)
from the same run's features; the market's median no-vig P(Over) on two-sided SOG lines (the weekly
evaluation's cache); outcomes from the postgame reconciliation (participants). Log loss at 1.5 /
2.5 / 3.5 for every arm and V2 on the same player-games, the paired difference (arm minus V2,
negative = better), and on two-sided SOG lines the market's log loss beside them. Read-only.

ROI (``roi.csv``, operator 2026-12-01: test EV from -10%): every side of SOG 1.5 and 2.5 at the 1 pm PT
price, one unit, best of all books and best of BetOnline / Novig / Kalshi / Pinnacle, where 2+ other
books quote both sides (hold 1.15 or less); by arm and EV band from -10%, each arm on its own slates with
V2 on the same plays beside it. SE clustered by slate, before fees. ``--no-roi`` skips it.

Short-stint paper rules (``stint.csv``, NHL Backlog P2.76, pre-registered 2026-12-01): SOG 2.5 at the same
best 1 pm price for skaters with 1-50 regular-season NHL games in 2025-26 (from the frozen MEM_ROLE
history), with 0 and 51+ beside them. Rule A backs every 2.5 Under; rule B skips every 2.5 Over (its blind
ROI is what the skip avoids). Only slates from 2026-12-02 count; earlier slates are listed as ``seen``.

    ./bin/python backend/nhl/scripts/grade_nhl_sog_candidate_shadows.py --start 2026-11-16 --end 2026-11-28
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import poisson

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import sog_candidate_shadows as shadow  # noqa: E402
from backend.nhl import sog_matchup_shadow as matchup  # noqa: E402

KEYS = ["game_id", "player_id"]
OUT = ROOT / "artifacts/analysis/nhl/sog_candidate_shadow_grades"
POSTGAME = ROOT / "artifacts/operational/nhl/postgame_reconciliation"


def log_loss(p: np.ndarray, y: np.ndarray) -> np.ndarray:
    p = np.clip(p, 1e-6, 1 - 1e-6)
    return -(y * np.log(p) + (1 - y) * np.log(1 - p))


def arm_names(day: str, retrospective: bool = False) -> list[str]:
    """Frozen arms that run on ``day`` plus the derived MATCHUP_SOG (live record only, from its first slate)."""
    names = [n for n in (a.name.split("=", 1)[1] for a in shadow.arms()) if shadow.runs_on(n, day, retrospective)]
    return names + (list(matchup.ARMS) if not retrospective and day >= matchup.FIRST_SLATE else [])


def slate_rows(day: str, retrospective: bool = False) -> pd.DataFrame:
    stamp = lambda c: pd.Timestamp(re.search(r"captured_at=(\d{8}T\d{6})", str(c)).group(1), tz="UTC")  # noqa: E731
    names = arm_names(day, retrospective)
    root = shadow.RETRO_OUTPUT_ROOT if retrospective else shadow.OUTPUT_ROOT
    caps = [c for c in shadow.runs_for(day)
            if all((shadow.output_dir(day, shadow.run_id_of(c), n, root) / "predictions.csv").is_file() for n in names)]
    if not caps:
        return pd.DataFrame()
    first = pd.to_datetime(pd.read_csv(caps[0] / "features.csv").game_start_utc, utc=True).min()
    before = [c for c in caps if stamp(c) < first]
    if not before:
        return pd.DataFrame()
    run_id = shadow.run_id_of(max(before, key=stamp))
    frame = None
    for n in names:
        p = pd.read_csv(shadow.output_dir(day, run_id, n, root) / "predictions.csv")
        if frame is None:
            frame = p[KEYS + ["eligible", "production_expected_sog"]].rename(columns={"production_expected_sog": "V2"})
        frame = frame.merge(p[KEYS + ["expected_sog"]].rename(columns={"expected_sog": n}), on=KEYS, how="left")
    files = sorted((POSTGAME / day).glob("*/canonical_skater_outcomes.csv"))
    if not files:
        return pd.DataFrame()
    o = pd.read_csv(files[-1])
    o = o[o.participation_state.astype(str).str.upper().str.startswith("PARTICIPA")]
    frame = frame.merge(o[KEYS + ["official_sog"]].astype("int64"), on=KEYS, how="inner")
    return frame.assign(slate_date=day, run_id=run_id)


def market(days: list[str]) -> pd.DataFrame:
    from backend.nhl import two_sided_lines
    from backend.nhl.scripts import build_nhl_weekly_model_evaluation as weekly
    loaded: list = []

    def lc():
        if not loaded:
            loaded.append(two_sided_lines.candidate_export.load_candidates(weekly.OPERATIONAL)[0])
        return loaded[0]

    rows = []
    for day in days:
        for g, p, line, mp in (weekly._cached_two_sided_keys(day, lc).get("sog") or []):
            if mp is not None:
                rows.append((int(g), int(p), float(line), float(mp)))
    return pd.DataFrame(rows, columns=KEYS + ["line", "market_p_over"])


EV_BANDS = [(-.10, 9, "-10%+"), (0, 9, "0%+"), (-.10, -.06, "-10..-6"), (-.06, -.03, "-6..-3"), (-.03, 0, "-3..0"),
            (0, .03, "0..3"), (.03, .06, "3..6"), (.06, .12, "6..12"), (.12, 9, "12+")]


def priced_sides(days: list[str], frame: pd.DataFrame) -> pd.DataFrame:
    """One row per player, line, side and book set at the best 1 pm price, with the outcome."""
    from backend.nhl.scripts import research_nhl_qualified_plays_vs_market as qv
    q = qv.quotes("1pm", sog_alternates=True, first_day=min(days))
    q = q[q.market.eq("player_shots_on_goal") & q.point.isin([1.5, 2.5]) & q.game_date.isin(days)].copy()
    q["dec"] = qv.dec(q.price)
    k = ["game_date", "who", "point"]
    q = q[q.dec > 1].groupby(k + ["outcome", "bookmaker"], observed=True).dec.max().reset_index()
    two = q.pivot_table(index=k + ["bookmaker"], columns="outcome", values="dec", observed=True).dropna().reset_index()
    two = two[(1 / two.Over + 1 / two.Under).between(.97, 1.15)]
    q = q.merge(two.groupby(k).size().rename("nb").reset_index(), on=k).merge(
        two[k + ["bookmaker"]].assign(own=1), on=k + ["bookmaker"], how="left")
    q = q[q.nb - q.own.fillna(0) >= 2]
    f = frame[KEYS + ["slate_date", "official_sog"]].copy()
    f["who"] = f.player_id.astype(int).map(qv.names()).map(qv.norm, na_action="ignore")
    f = f[f.who.notna() & ~f.duplicated(["slate_date", "who"], keep=False)]
    q = q.merge(f, left_on=["game_date", "who"], right_on=["slate_date", "who"])
    q["won"] = np.where(q.outcome.eq("Over"), q.official_sog > q.point, q.official_sog < q.point)
    sets = [("all books", q), ("four books", q[q.bookmaker.isin(qv.MY_BOOKS)])]
    return pd.concat([x.sort_values("dec").drop_duplicates(KEYS + ["point", "outcome"], keep="last").assign(books=n) for n, x in sets])


def roi_table(days: list[str], frame: pd.DataFrame, names: list[str]) -> pd.DataFrame:
    s = priced_sides(days, frame).merge(frame[KEYS + names], on=KEYS)
    s["pl"] = np.where(s.won, s.dec - 1, -1.0)
    rows = []
    for arm in names[1:]:
        g = s[s[arm].notna()]
        for model in ("V2", arm):
            over = poisson.sf(g.point.astype(int), g[model])
            ev = np.where(g.outcome.eq("Over"), over, 1 - over) * g.dec.to_numpy() - 1
            for (books, line), idx in g.groupby(["books", "point"]).indices.items():
                z, e = g.iloc[idx], ev[idx]
                for lo, hi, label in EV_BANDS:
                    x = z[(e >= lo) & (e < hi)]
                    if len(x):
                        m, c = x.pl.mean(), (x.pl - x.pl.mean()).groupby(x.slate_date).sum()
                        rows.append({"arm": arm, "model": model, "books": books, "line": line, "ev": label, "n": len(x),
                                     "slates": int(x.slate_date.nunique()), "won": x.won.mean(), "roi": m, "se": np.sqrt((c ** 2).sum()) / len(x)})
    return pd.DataFrame(rows)


STINT_FIRST_SLATE = "2026-12-02"  # P2.76: slates before this were used to find the rule
STINT_SEASON = 2025  # prior season 2025-26, regular-season games in the frozen history


def prior_games() -> pd.Series:
    h = pd.read_csv(shadow.MEM_ROLE_HISTORY, usecols=["player_id", "game_id"])
    return h[h.game_id // 1_000_000 == STINT_SEASON].groupby("player_id").game_id.nunique().rename("prior_games")


def stint_table(sides: pd.DataFrame, prior: pd.Series) -> pd.DataFrame:
    s = sides[sides.point.eq(2.5)].merge(prior, left_on="player_id", right_index=True, how="left")
    g = s.prior_games.fillna(0)
    s = s.assign(group=np.select([g.eq(0), g.le(50)], ["0", "1-50"], "51+"),
                 period=np.where(s.slate_date >= STINT_FIRST_SLATE, "counted", "seen"),
                 pl=np.where(s.won, s.dec - 1, -1.0))
    rows = []
    for (period, books, group, side), x in s.groupby(["period", "books", "group", "outcome"]):
        m = x.pl.mean()
        se = {c: np.sqrt(((x.pl - m).groupby(x[c]).sum() ** 2).sum()) / len(x) for c in ("slate_date", "player_id")}
        rule = {("1-50", "Under"): "A back", ("1-50", "Over"): "B skip"}.get((group, side), "")
        rows.append({"period": period, "books": books, "prior_games": group, "side": side, "rule": rule, "n": len(x),
                     "players": int(x.player_id.nunique()), "slates": int(x.slate_date.nunique()), "won": x.won.mean(),
                     "price_p": (1 / x.dec).mean(), "roi": m, "se_slate": se["slate_date"], "se_player": se["player_id"]})
    return pd.DataFrame(rows)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--no-roi", action="store_true")
    ap.add_argument("--retrospective", action="store_true", help="grade the retrospective record (V2 rescored)")
    args = ap.parse_args()
    days = pd.date_range(args.start, args.end).strftime("%Y-%m-%d").tolist()
    parts = [slate_rows(d, args.retrospective) for d in days]
    frame = pd.concat([p for p in parts if len(p)], ignore_index=True) if any(len(p) for p in parts) else pd.DataFrame()
    if frame.empty:
        print("NHL_SOG_CANDIDATE_GRADES=" + json.dumps({"status": "NO_GRADED_ROWS", "days": days}))
        return 0
    # each arm is graded on the slates it ran (ARM_FIRST_SLATE), against V2 on the same player-games
    names = ["V2"] + [n for n in [a.name.split("=", 1)[1] for a in shadow.arms()] + list(matchup.ARMS) if n in frame.columns]
    frame = frame.dropna(subset=["V2"])
    rows = []
    for line in shadow.LINES:
        for k in names:
            g = frame[frame[k].notna()]
            y = (g.official_sog > line).astype(float).to_numpy()
            base = log_loss(poisson.sf(int(line), g.V2.to_numpy()), y)
            ll = log_loss(poisson.sf(int(line), g[k].to_numpy()), y)
            rows.append({"set": "all player-games", "line": line, "model": k, "n": len(g), "slates": int(g.slate_date.nunique()),
                         "log_loss": ll.mean(), "diff_vs_v2_x1000": 1e3 * (ll - base).mean()})
    mk = frame.merge(market(sorted(frame.slate_date.unique())), on=KEYS, how="inner")
    for line, gl in mk.groupby("line"):
        y_all = (gl.official_sog > line).astype(float).to_numpy()
        rows.append({"set": "two-sided lines", "line": line, "model": "MARKET", "n": len(gl),
                     "log_loss": log_loss(gl.market_p_over.to_numpy(), y_all).mean()})
        for k in names:
            g = gl[gl[k].notna()]
            y = (g.official_sog > line).astype(float).to_numpy()
            base = log_loss(poisson.sf(int(line), g.V2.to_numpy()), y)
            ll = log_loss(poisson.sf(int(line), g[k].to_numpy()), y)
            rows.append({"set": "two-sided lines", "line": line, "model": k, "n": len(g), "log_loss": ll.mean(),
                         "market_same_rows": log_loss(g.market_p_over.to_numpy(), y).mean(),
                         "diff_vs_v2_x1000": 1e3 * (ll - base).mean()})
    t = pd.DataFrame(rows)
    out = OUT / (f"retrospective_{args.start}_{args.end}" if args.retrospective else f"{args.start}_{args.end}")
    out.mkdir(parents=True, exist_ok=True)
    t.round(5).to_csv(out / "grades.csv", index=False)
    roi = pd.DataFrame() if args.no_roi else roi_table(sorted(frame.slate_date.unique()), frame, names)
    if len(roi):
        roi.round(5).to_csv(out / "roi.csv", index=False)
    stint = pd.DataFrame() if args.no_roi else stint_table(priced_sides(sorted(frame.slate_date.unique()), frame), prior_games())
    if len(stint):
        stint.round(5).to_csv(out / "stint.csv", index=False)
    summary = {"days": days, "slates_graded": int(frame.slate_date.nunique()), "player_games": int(len(frame)),
               "two_sided_rows": int(len(mk)), "arms": names[1:], "runs": sorted(frame.run_id.unique().tolist())}
    (out / "summary.json").write_text(json.dumps(summary, indent=1) + "\n")
    print("NHL_SOG_CANDIDATE_GRADES=" + json.dumps({k: v for k, v in summary.items() if k != "runs"}))
    print(t.round(4).to_string(index=False))
    if len(roi):
        print(roi[roi.ev.isin(["-10%+", "0%+"])].round(4).to_string(index=False))
    if len(stint):
        print(stint.round(4).to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
