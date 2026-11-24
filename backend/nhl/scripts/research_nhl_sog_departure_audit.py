#!/usr/bin/env python3
"""SOG 1.5: which inputs make the model's departures from the market wrong? (P2.44, 2026-11-24)

Research only, read-only (operator: "Yes, audit departures"). Every SOG generation has looked like it
overstates Overs; the role-change input test (2026-11-24) found the level right and the error in the
departures: where the model sits 2-10 points from the market, results land near the market's price.

Rows: V2 recipe (sog_hgb_features.FEATURES) scored out of sample at SOG 1.5 --
  2025-26 fold A (fit 2024-25, score games before 2026-01-01) and fold B (fit 2024-25 plus those,
  score 2026-01..04), market = median no-vig across books that quote both sides in the 7 pm ET
  snapshot (`backend/nhl/exports/odds_history/<date>/odds_event_wrappers.json`);
  2026-27 live (fit both seasons, score graded rows), market = the weekly evaluation's two-sided
  consensus (`research_nhl_sog_game_lines_ppunit.market_rows`).
departure = model P(Over 1.5) - market; realized = Over (0/1) - market.

  1. Realization: slope of realized on departure (1 = the departure is all real, 0 = all noise),
     overall, by side, by size and by input segment, with date-clustered bootstrap intervals.
  2. Inputs: regress departure, and realized, on the standardized inputs. An input that moves the
     model away from the market without moving the result the same way is one the model over-reads.
"""
from __future__ import annotations

import glob
import json
import os
import re
import sys
import unicodedata
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import poisson

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl.scripts import build_nhl_weekly_model_evaluation as weekly  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_game_lines_ppunit as glp  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_situation_ablation as abl  # noqa: E402
from backend.nhl.sog_hgb_features import FEATURES  # noqa: E402

OUT = ROOT / "artifacts/analysis/nhl/sog_departure_audit_2026-11-24"
ODDS = ROOT / "backend/nhl/exports/odds_history"
KEYS = ["game_id", "player_id"]
LIVE_START, LIVE_END = "2026-10-25", "2026-11-23"
SOG_MARKETS = ("player_shots_on_goal", "player_shots_on_goal_alternate")
# team nicknames -> codes, as in research_nhl_sog_over_1_5_historical_bands.py (a script, not importable)
NICK = {"ducks": "ANA", "bruins": "BOS", "sabres": "BUF", "flames": "CGY", "hurricanes": "CAR", "blackhawks": "CHI",
        "avalanche": "COL", "blue jackets": "CBJ", "stars": "DAL", "red wings": "DET", "oilers": "EDM", "panthers": "FLA",
        "kings": "LAK", "wild": "MIN", "canadiens": "MTL", "predators": "NSH", "devils": "NJD", "islanders": "NYI",
        "rangers": "NYR", "senators": "OTT", "flyers": "PHI", "penguins": "PIT", "sharks": "SJS", "kraken": "SEA",
        "blues": "STL", "lightning": "TBL", "maple leafs": "TOR", "mammoth": "UTA", "hockey club": "UTA",
        "canucks": "VAN", "golden knights": "VGK", "capitals": "WSH", "jets": "WPG"}


def norm(s) -> str:
    s = unicodedata.normalize("NFKD", str(s)).encode("ascii", "ignore").decode().lower().replace("-", " ")
    return re.sub(r"[^a-z ]", "", s).strip()


def tnorm(s) -> str:
    s = norm(s)
    if len(s) == 3:
        return s.upper()
    return next((c for n, c in sorted(NICK.items(), key=lambda kv: -len(kv[0])) if s.endswith(n)), s)


def implied(american: float) -> float:
    return 100 / (american + 100) if american > 0 else -american / (-american + 100)


def reference():
    import psycopg
    from dotenv import dotenv_values
    from backend.nhl.database_access import database_url
    env = {**os.environ, **{k: v for k, v in dotenv_values(ROOT / "backend/.env").items() if v is not None}}
    with psycopg.connect(database_url("research", environ=env), prepare_threshold=None) as c, c.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cur.execute("SELECT game_id::bigint, game_date, home_team_code, away_team_code FROM nhl.games WHERE season = 2025")
        games = pd.DataFrame(cur.fetchall(), columns=["game_id", "game_date", "home", "away"])
        cur.execute("SELECT player_id::bigint, full_name FROM nhl.players")
        names = pd.DataFrame(cur.fetchall(), columns=["player_id", "full_name"])
    games["key"] = games.game_date.astype(str) + "|" + games.home.map(tnorm) + "|" + games.away.map(tnorm)
    return games, names


def history_market(games: pd.DataFrame, names: pd.DataFrame) -> pd.DataFrame:
    """2025-26 SOG 1.5: per book no-vig P(Over) where the book quotes both sides; median across books."""
    rows = []
    for d in sorted(glob.glob(str(ODDS / "2025-1*")) + glob.glob(str(ODDS / "2026-0[1-4]*"))):
        p = Path(d) / "odds_event_wrappers.json"
        if not p.is_file():
            continue
        for w in json.loads(p.read_text()):
            ev = w.get("data") or {}
            key = f"{Path(d).name}|{tnorm(ev.get('home_team'))}|{tnorm(ev.get('away_team'))}"
            for b in ev.get("bookmakers", []):
                for m in b.get("markets", []):
                    if m["key"] in SOG_MARKETS:
                        for o in m["outcomes"]:
                            if o.get("point") == 1.5:
                                rows.append((key, norm(o.get("description")), o["name"].upper(), b["key"], o["price"]))
    q = pd.DataFrame(rows, columns=["key", "who", "side", "book", "american"]).drop_duplicates(["key", "who", "side", "book"])
    q["ip"] = q.american.map(implied)
    w = q.pivot_table(index=["key", "who", "book"], columns="side", values="ip").dropna().reset_index()
    w["p"] = w.OVER / (w.OVER + w.UNDER)
    m = w.groupby(["key", "who"]).agg(market_p_over=("p", "median"), books=("book", "nunique")).reset_index()
    m = m.merge(games[["key", "game_id"]], on="key")
    nm = names.assign(who=names.full_name.map(norm)).drop_duplicates("who", keep=False)[["who", "player_id"]]
    return m.merge(nm, on="who")[KEYS + ["market_p_over", "books"]]


def live_market() -> pd.DataFrame:
    days = [d for d in weekly._days(LIVE_START, LIVE_END) if weekly._summary(d)]
    m = glp.market_rows(days)
    return m[m.line.eq(1.5)].drop_duplicates(KEYS)[KEYS + ["market_p_over"]].assign(books=np.nan)


def realization(g: pd.DataFrame, seed: int = 20261124, reps: int = 500) -> dict:
    """Slope of realized on departure through the origin, with a date-clustered bootstrap interval."""
    by = g.assign(xy=g.dep * g.real, xx=g.dep ** 2).groupby("game_date")[["xy", "xx"]].sum()
    slope = by.xy.sum() / by.xx.sum()
    rng = np.random.default_rng(seed)
    idx = rng.integers(0, len(by), size=(reps, len(by)))
    boot = by.xy.to_numpy()[idx].sum(1) / by.xx.to_numpy()[idx].sum(1)
    return {"n": int(len(g)), "dates": int(len(by)), "slope": round(float(slope), 3),
            "ci95": [round(float(v), 3) for v in np.percentile(boot, [2.5, 97.5])],
            "won": round(float(g.y.mean()), 4), "model": round(float(g.p.mean()), 4), "market": round(float(g.market_p_over.mean()), 4)}


def segments(f: pd.DataFrame) -> dict[str, pd.Series]:
    """Input-based segments (all strict prior, from the V2 features)."""
    cut = lambda s, b, lab: pd.cut(s, b, labels=lab)
    return {
        "games this season": cut(f.games_season, [-1, 4, 9, 19, 999], ["0-4", "5-9", "10-19", "20+"]),
        "TOI last 5 vs last 10": cut(f.toi_avg_5 - f.toi_avg_10, [-99, -1, -0.3, 0.3, 1, 99], ["down 1+", "down 0.3-1", "flat", "up 0.3-1", "up 1+"]),
        "TOI last 10 vs season": cut(f.toi_avg_10 - f.toi_season, [-99, -1, 1, 99], ["below 1+", "within 1", "above 1+"]),
        "SOG/60 last 5 vs last 20": cut(f.sog60_5 - f.sog60_20, [-99, -2, -0.5, 0.5, 2, 99], ["cold 2+", "cold 0.5-2", "flat", "hot 0.5-2", "hot 2+"]),
        "SOG/60 season vs prior season": cut(f.sog60_season - f.sog60_prior_season, [-99, -2, -0.5, 0.5, 2, 99], ["down 2+", "down 0.5-2", "flat", "up 0.5-2", "up 2+"]),
        "PP TOI last 10": cut(f.pp_toi_avg_10.fillna(0), [-0.01, 0.25, 1, 2, 3, 99], ["0-0.25", "0.25-1", "1-2", "2-3", "3+"]),
        "position": f.is_defense.map({0: "F", 1: "D"}),
        "home": f.is_home.map({0: "away", 1: "home"}),
        "rest days": cut(f.rest_days, [-1, 1, 2, 99], ["back-to-back", "1 day off", "2+"]),
        "team shots for last 10": pd.qcut(f.team_sf_10, 3, labels=["low", "mid", "high"]),
        "opponent shots against last 10": pd.qcut(f.opp_sa_10, 3, labels=["low", "mid", "high"]),
        "market price": cut(f.market_p_over, [0, 0.35, 0.5, 0.65, 1], ["<35%", "35-50%", "50-65%", "65%+"]),
        "window": f.window,
    }


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    logs, pos = research.pull()
    frame = research.build(logs, pos)
    frame["game_id"], frame["player_id"] = frame.game_id.astype("int64"), frame.player_id.astype("int64")
    ok = frame.toi_avg_10.notna() & frame.shrunk_lambda_180.notna()
    s24, s25 = frame[frame.season.eq(2024) & ok], frame[frame.season.eq(2025) & ok]
    cut = pd.Timestamp(abl.HOLDOUT_START)
    a, b = s25[s25.game_date < cut].copy(), s25[s25.game_date >= cut].copy()
    a["lam"] = abl._fit(s24, FEATURES).predict(a[FEATURES].astype(float).to_numpy())
    b["lam"] = abl._fit(pd.concat([s24, a]), FEATURES).predict(b[FEATURES].astype(float).to_numpy())
    games, names = reference()
    hist = pd.concat([a.assign(window="2025-26 Oct-Dec"), b.assign(window="2025-26 Jan-Apr")]).merge(history_market(games, names), on=KEYS)
    live = frame[frame.season.eq(2026) & ok & (frame.game_date >= pd.Timestamp(LIVE_START))].copy()
    live["lam"] = abl._fit(pd.concat([s24, s25]), FEATURES).predict(live[FEATURES].astype(float).to_numpy())
    live = live.merge(live_market(), on=KEYS).assign(window="2026-27 live")
    f = pd.concat([hist, live], ignore_index=True)
    f = f[f.market_p_over.between(0.02, 0.98)].copy()
    f["p"] = poisson.sf(1, f.lam.clip(0.02))
    f["y"] = (f.shots_on_goal >= 2).astype(float)
    f["dep"], f["real"] = f.p - f.market_p_over, f.y - f.market_p_over
    f["side"] = np.where(f.dep > 0, "model above market (Over lean)", "model below market (Under lean)")
    f["size"] = pd.cut(f.dep.abs(), [0, 0.02, 0.05, 0.10, 1], labels=["0-2", "2-5", "5-10", "10+"])
    res = {"rows": int(len(f)), "by_window": f.window.value_counts().to_dict(),
           "overall": realization(f), "level": {"model": round(float(f.p.mean()), 4), "market": round(float(f.market_p_over.mean()), 4), "won": round(float(f.y.mean()), 4)}}
    tabs = []
    for side, g in f.groupby("side"):
        tabs.append({"segment": "side", "value": side, **realization(g)})
        for size, h in g.groupby("size", observed=True):
            tabs.append({"segment": f"size, {side}", "value": str(size), **realization(h)})
    for name, s in segments(f).items():
        for side, g in f.assign(seg=s).groupby("side"):
            for val, h in g.groupby("seg", observed=True):
                if len(h) >= 150:
                    tabs.append({"segment": f"{name}, {side}", "value": str(val), **realization(h)})
    t = pd.DataFrame(tabs)
    t.to_csv(OUT / "realization_by_segment.csv", index=False)
    # Inputs: departure and realized regressed on standardized inputs (same rows)
    cols = [c for c in FEATURES if f[c].notna().mean() > 0.95]
    X = f[cols].astype(float)
    X = (X - X.mean()) / X.std()
    keep = X.notna().all(1)
    Xm = np.column_stack([np.ones(keep.sum()), X[keep].to_numpy()])
    coef = lambda y: np.linalg.lstsq(Xm, y[keep].to_numpy(), rcond=None)[0][1:]
    inputs = pd.DataFrame({"input": cols, "moves_departure": coef(f.dep), "moves_realized": coef(f.real)})
    inputs["over_read"] = inputs.moves_departure - inputs.moves_realized
    inputs = inputs.reindex(inputs.over_read.abs().sort_values(ascending=False).index).round(4)
    inputs.to_csv(OUT / "inputs_departure_vs_realized.csv", index=False)
    f[KEYS + ["game_date", "window", "lam", "p", "market_p_over", "books", "y", "dep"] + FEATURES].to_csv(OUT / "rows.csv.gz", index=False)
    (OUT / "summary.json").write_text(json.dumps(res, indent=1, default=str) + "\n")
    pd.set_option("display.width", 250)
    print(json.dumps(res, indent=1, default=str))
    print(t.to_string(index=False))
    print(inputs.to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
