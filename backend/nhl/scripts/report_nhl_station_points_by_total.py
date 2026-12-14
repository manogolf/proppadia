#!/usr/bin/env python3
"""Station Points bets by game total: the 6.5 Unders test (NHL Backlog P2.118). Read-only.

The operator's graded NHL Points bets (base station history plus the saved dailies in
artifacts/analysis/nhl/8rain_bets/daily/, deduplicated by Wager ID, P/L = Net P/L when the
export has it) are matched to each game's morning total: the median total line across books
plus the no-vig Over lean (0.5 goal per 10 points), as in the P2.55 game-total inputs. Lines
come from the morning odds capture; the 6.5 split uses the posted (median) line; slates without captured totals (before about 2026-10-26)
use the Odds API history in game_lines_history_2026-11-16 (14:00 UTC).

Pre-registered 2026-12-04: from the 2026-12-05 slate the operator skips Points Unders in games
with a total of 6.5 or more. Reported per period: baseline 2026-10-01..12-04 and the test from
12-05, Unders and Overs by total band (6.0 or less / 6.5 or more), with any 6.5+ Unders placed
anyway shown on their own line.

    ./bin/python backend/nhl/scripts/report_nhl_station_points_by_total.py
"""
from __future__ import annotations

import argparse
import glob
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl import points_candidate_shadows as live  # noqa: E402
from backend.nhl.scripts import research_nhl_points_game_totals as gt  # noqa: E402

DAILY = ROOT / "artifacts/analysis/nhl/8rain_bets/daily"
BASE = ROOT / "tmp/betonline_history/8rainstation_2024_01_to_2026_11_16_graded.csv"
SEASON_START = "2026-10-01"
TEST_START = "2026-12-05"
HIGH = 6.5


def station_points(start: str = SEASON_START) -> pd.DataFrame:
    frames = [pd.read_csv(BASE, low_memory=False)] + [pd.read_csv(f) for f in sorted(glob.glob(str(DAILY / "*.csv")))]
    d = pd.concat(frames, ignore_index=True)
    d = d[d.League.eq("NHL")].drop_duplicates("Wager ID", keep="last")
    d["ev"] = pd.to_datetime(d["Event Date"])
    d = d[(d.ev >= start) & d.Bet.str.contains(" Points ", na=False) & d.Grade.isin(["W", "L"])].copy()
    d["side"] = d.Bet.str.extract(r"\b(Over|Under)\b")[0]
    d["pl"] = d["Net P/L"].fillna(d["$ W/L"]) if "Net P/L" in d else d["$ W/L"]
    d["slate"] = d.ev.dt.strftime("%Y-%m-%d")  # station event times are evening local; same date as the ET slate
    return d


def game_totals(days: set[str]) -> pd.DataFrame:
    rows = []
    for day in sorted(days):
        p = live.morning_observation(day)
        if p is None:
            continue
        t = pd.read_json(p, lines=True)
        if "market" not in t:
            continue
        t = t[t.market.isin(["h2h", "totals"])]
        for x in t.itertuples():
            if pd.Timestamp(x.commence_time).tz_convert("America/New_York").strftime("%Y-%m-%d") == day:
                rows.append((day, x.home_team, x.away_team, x.bookmaker, x.market, x.outcome, x.point, x.price))
    cap = pd.DataFrame(rows, columns=["game_date", "home", "away", "book", "market", "outcome", "point", "price"])
    have = set(cap.loc[cap.market.eq("totals"), "game_date"])
    hist = gt.historical()
    hist = hist[hist.game_date.isin(days - have)]
    g = gt.summarize(pd.concat([cap[cap.game_date.isin(have)], hist], ignore_index=True))
    g["game_total"] = g.total_line + (g.p_over - 0.5).fillna(0) * 5.0
    return g[["game_date", "home", "away", "total_line", "game_total"]]


def summary(x: pd.DataFrame) -> pd.Series:
    return pd.Series({"bets": len(x), "W": int((x.Grade == "W").sum()), "L": int((x.Grade == "L").sum()),
                      "win_pct": round(100 * (x.Grade == "W").mean(), 1) if len(x) else np.nan,
                      "stake": round(x.Amount.sum(), 2), "pl": round(x.pl.sum(), 2),
                      "roi": round(100 * x.pl.sum() / x.Amount.sum(), 1) if x.Amount.sum() else np.nan})


def build(start: str = SEASON_START) -> pd.DataFrame:
    d = station_points(start)
    g = game_totals(set(d.slate))
    # Team codes, not names: the station and the odds feed spell some teams differently ("St. Louis Blues").
    for frame, home, away in ((d, "Home", "Away"), (g, "home", "away")):
        frame["home_code"], frame["away_code"] = (frame[c].map(gt.CODES).fillna(frame[c]) for c in (home, away))
    d = d.merge(g, left_on=["slate", "home_code", "away_code"], right_on=["game_date", "home_code", "away_code"], how="left")
    d["period"] = np.where(d.slate >= TEST_START, f"test from {TEST_START}", f"baseline to {TEST_START}")
    # The rule uses the posted total (median line across books), as the operator sees it.
    d["total"] = np.where(d.total_line.isna(), "no line", np.where(d.total_line >= HIGH, "6.5+", "6.0 or less"))
    return d


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", default=SEASON_START)
    args = ap.parse_args(argv)
    d = build(args.start)
    print(f"Points bets {len(d)}, matched to a game total {d.game_total.notna().sum()}, "
          f"{d.slate.min()}..{d.slate.max()}")
    for side in ("Under", "Over"):
        x = d[d.side.eq(side)]
        print(f"\nPoints {side}")
        print(x.groupby(["period", "total"]).apply(summary, include_groups=False).to_string())
        print(x.groupby("period").apply(summary, include_groups=False).to_string())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
