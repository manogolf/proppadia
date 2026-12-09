#!/usr/bin/env python3
"""SOG matchup screen: does V2 bend with the opponent (and own team) like hockey does? (NHL Backlog P2.116; read-only)

Operator 2026-12-09: "sports prediction is difficult at best ... there is learning from more data. yes build it." The live
maker's filled SOG 2.5 Unders lose where a matchup read says the player will shoot; P2.84 showed a player's own history
against a team is noise (4-6 games a pair), so this tests the team side, learned from every player-game, relearned daily.

Fixed before grading:
  ratings   opponent shots allowed per game (F) and own team shots for per game (G), this season's games before the date
            blended with K=40 games of last season's rate; each divided by that day's mean over teams
  baseline  player SOG per game, this season before the date blended with K=20 games of last season (league mean if none)
  bend      Poisson sog ~ baseline * exp(a + b log F + c log G), fit by season (actual), and the same fit on V2's
            predicted mean in place of sog (how V2 bends); b, c = opponent and own-team bends
  arm       MATCHUP_SOG = V2 * F^(db) * G^(dc), db/dc = actual minus V2 bend from this season's games before the date,
            shrunk toward last season's full-season gap with N0 = 3000 player-games
  grade     Gate 1 SOG per game by opponent fifths (actual, V2, arm, each over baseline); Gate 2 Poisson log loss vs V2 by
            window (SE by slate); Gate 3 the screen on every two-sided SOG 2.5 line in 2026-10-01..11-30 (median no-vig of
            all books at the last odds snapshot before puck drop): Unders each model prices below the market, won minus price

    ./bin/python backend/nhl/scripts/research_nhl_sog_matchup_bend.py
"""
from __future__ import annotations

import glob
import re
import sys
import unicodedata
from pathlib import Path

import numpy as np
import pandas as pd
import statsmodels.api as sm
from scipy.stats import poisson

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research  # noqa: E402

PRED = ROOT / "artifacts/analysis/nhl/sog_hgb_count_model/vs_opponent_2026-12-02/predictions.pkl"   # V2 per player-game
ODDS = ROOT / "artifacts/operational/nhl/odds_observations/season=2026"
NAMES = ROOT / "backend/nhl/exports/daily/names"
OUT = ROOT / "artifacts/analysis/nhl/sog_matchup_bend_2026-12-09"
DEF_K, BASE_K, N0 = 40, 20, 3000


def norm(s) -> str:
    return re.sub(r"[^a-z]", "", unicodedata.normalize("NFKD", str(s)).encode("ascii", "ignore").decode().lower())


def player_games() -> pd.DataFrame:
    logs, _ = research.pull()
    g = logs[logs.game_type.eq("02") & logs.toi_minutes.gt(0)].copy()
    g["team"] = np.where(g.is_home.astype(bool), g.home_team_id, g.away_team_id).astype(int)
    g["opp"] = np.where(g.is_home.astype(bool), g.away_team_id, g.home_team_id).astype(int)
    g["sog"] = g.shots_on_goal.fillna(0.0)
    g["season"] = g.season.astype(int)
    return g.drop_duplicates(["game_id", "player_id"])


def rated(g: pd.DataFrame) -> pd.DataFrame:
    """Each player-game with F (opponent shots allowed factor), G (own team shots for factor) and the player baseline, all
    from games strictly before its date."""
    tg = g.groupby(["season", "game_id", "game_date", "team", "opp"], as_index=False).sog.sum()
    tg = tg.rename(columns={"sog": "sf"})
    tg = tg.merge(tg[["game_id", "team", "sf"]].rename(columns={"team": "opp", "sf": "sa"}), on=["game_id", "opp"], how="left")
    tg = tg.dropna(subset=["sa"])
    last = tg.groupby(["season", "team"])[["sf", "sa"]].mean()
    out = []
    for season, s in tg.groupby("season"):
        prev = last.loc[season - 1] if season - 1 in last.index.get_level_values(0) else None
        lg_sf = float(prev.sf.mean()) if prev is not None else float(s.sf.mean())
        for d in sorted(s.game_date.unique()):
            before = s[s.game_date < d].groupby("team")[["sf", "sa"]].agg(["sum", "count"])
            teams = sorted(set(s.team))
            r = pd.DataFrame(index=teams)
            for col in ("sf", "sa"):
                base = prev[col].reindex(teams).fillna(lg_sf) if prev is not None else pd.Series(lg_sf, index=teams)
                tot = before[(col, "sum")].reindex(teams).fillna(0) if len(before) else 0
                n = before[(col, "count")].reindex(teams).fillna(0) if len(before) else 0
                r[col] = (tot + DEF_K * base) / (n + DEF_K)
            r["F"] = r.sa / r.sa.mean()
            r["G"] = r.sf / r.sf.mean()
            out.append(r.assign(season=season, game_date=d).rename_axis("team").reset_index())
    R = pd.concat(out, ignore_index=True)
    g = g.merge(R[["season", "game_date", "team", "G"]], on=["season", "game_date", "team"])
    g = g.merge(R[["season", "game_date", "team", "F"]].rename(columns={"team": "opp"}), on=["season", "game_date", "opp"])
    # player baseline: strictly earlier games this season + K games of last season's rate
    g = g.sort_values(["player_id", "season", "game_date"])
    prev = g.groupby(["player_id", "season"]).sog.mean().rename("prev_rate").reset_index()
    prev["season"] += 1
    g = g.merge(prev, on=["player_id", "season"], how="left")
    league = g.groupby("season").sog.mean()
    g["prev_rate"] = g.prev_rate.fillna(g.season.map(league.shift(1)).fillna(g.season.map(league)))
    p = g.groupby(["player_id", "season"])
    n = p.cumcount()
    s = p.sog.cumsum() - g.sog
    g["base"] = ((s + BASE_K * g.prev_rate) / (n + BASE_K)).clip(lower=0.05)
    return g


def bend(y, base, F, G) -> np.ndarray:
    """[a, b, c] of Poisson y ~ base * exp(a + b log F + c log G) (quasi-Poisson when y is a model's mean)."""
    X = sm.add_constant(np.column_stack([np.log(F), np.log(G)]))
    return sm.GLM(np.asarray(y, float), X, family=sm.families.Poisson(), offset=np.log(base)).fit().params


def arm(t: pd.DataFrame) -> pd.Series:
    """MATCHUP_SOG per test row, its bend gaps learned from this season's games before each date (walk-forward)."""
    out = pd.Series(np.nan, index=t.index)
    for season, s in t.groupby("season"):
        prior = t[t.season.eq(season - 1)]
        if len(prior):
            pa, pv = bend(prior.sog, prior.base, prior.F, prior.G), bend(prior.V2, prior.base, prior.F, prior.G)
            gap0 = pa[1:] - pv[1:]
        else:
            gap0 = np.zeros(2)
        for d in sorted(s.date.unique()):
            b = s[s.date < d]
            gap = gap0
            if len(b) >= 500:
                w = len(b) / (len(b) + N0)
                gap = w * (bend(b.sog, b.base, b.F, b.G)[1:] - bend(b.V2, b.base, b.F, b.G)[1:]) + (1 - w) * gap0
            m = s.date.eq(d)
            out[s.index[m]] = s.V2[m] * s.F[m] ** gap[0] * s.G[m] ** gap[1]
    return out


def market_25() -> pd.DataFrame:
    """Median no-vig P(Under 2.5 SOG) over all books, last snapshot before puck drop, per slate and player name."""
    imp = lambda a: -a / (-a + 100) if a < 0 else 100 / (a + 100)  # noqa: E731
    rows = []
    for day_dir in sorted(ODDS.glob("slate_date=2026-1[01]-*")):
        day = day_dir.name.split("=")[1]
        parts = []
        for f in day_dir.glob("observation=*/normalized_odds.jsonl"):
            q = pd.read_json(f, lines=True)
            if "market" not in q:
                continue
            q = q[q.market.eq("player_shots_on_goal") & q.point.eq(2.5) & q.outcome.isin(["Over", "Under"])]
            if len(q):
                parts.append(q.assign(snap=pd.Timestamp(re.search(r"observation=(\d{8}T\d{6})", str(f)).group(1), tz="UTC")))
        if not parts:
            continue
        q = pd.concat(parts)
        q = q[q.snap < pd.to_datetime(q.commence_time, utc=True)]
        q = q[q.snap.eq(q.groupby("description").snap.transform("max"))]
        w = q.pivot_table(index=["description", "bookmaker"], columns="outcome", values="price", aggfunc="last").dropna()
        if w.empty:
            continue
        w["pu"] = [imp(u) / (imp(u) + imp(o)) for u, o in zip(w.Under, w.Over)]
        m = w.groupby(level="description").pu.median().reset_index()
        rows.append(m.assign(date=day, k=m.description.map(norm)))
    return pd.concat(rows, ignore_index=True)


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    g = rated(player_games())
    v = pd.read_pickle(PRED)[["window", "date", "game_id", "player_id", "V2"]]
    t = v.merge(g[["game_id", "player_id", "season", "sog", "base", "F", "G"]], on=["game_id", "player_id"])
    t["MATCHUP_SOG"] = arm(t)
    t = t.dropna(subset=["MATCHUP_SOG"])
    lines = ["# SOG matchup bend (P2.116) 2026-12-09", ""]
    lines.append("## Bend by season (Poisson; b = opponent shots allowed, c = own team shots for)")
    for season, s in g[g.season.ge(2024)].groupby("season"):
        a = bend(s.sog, s.base, s.F, s.G)
        row = f"- {season}: actual b {a[1]:+.2f} c {a[2]:+.2f} ({len(s)} player-games)"
        tv = t[t.season.eq(season)]
        if len(tv):
            bv = bend(tv.V2, tv.base, tv.F, tv.G)
            bs = bend(tv.sog, tv.base, tv.F, tv.G)
            row += f"; on V2 rows actual b {bs[1]:+.2f} c {bs[2]:+.2f}, V2 b {bv[1]:+.2f} c {bv[2]:+.2f} ({len(tv)})"
        lines.append(row)
    lines += ["", "## Gate 1: SOG per game over baseline by opponent fifths (F)"]
    for w, s in t.groupby("window"):
        s = s.assign(q=pd.qcut(s.F, 5, labels=["stingiest", "2", "3", "4", "loosest"]))
        tab = s.groupby("q", observed=True).apply(lambda x: pd.Series({
            "n": len(x), "F": x.F.mean(), "actual": x.sog.sum() / x.base.sum(), "V2": x.V2.sum() / x.base.sum(),
            "MATCHUP_SOG": x.MATCHUP_SOG.sum() / x.base.sum()}), include_groups=False)
        lines += [f"### {w}", "", tab.round(3).to_string(), ""]
    lines += ["## Gate 2: Poisson log loss x1000, arm minus V2 (SE by slate)"]
    t["ll_v2"] = -poisson.logpmf(t.sog, t.V2)
    t["ll_m"] = -poisson.logpmf(t.sog, t.MATCHUP_SOG)
    for w, s in t.groupby("window"):
        dd = s.groupby("date").apply(lambda x: (x.ll_m - x.ll_v2).sum(), include_groups=False)
        lines.append(f"- {w}: {1000 * dd.sum() / len(s):+.2f} (SE {1000 * dd.std() * np.sqrt(len(dd)) / len(s):.2f}), {len(s)} player-games, {len(dd)} slates")
    # Gate 3: the screen on every two-sided SOG 2.5 line, 2026-10-01..11-30
    m = market_25()
    nm = pd.concat([pd.read_csv(f, usecols=["player_id", "full_name"]).assign(date=Path(f).stem.split("_")[1])
                    for f in glob.glob(str(NAMES / "names_2026-1[01]-*.csv"))]).drop_duplicates(["date", "player_id"])
    nm["k"] = nm.full_name.map(norm)
    s = t[t.window.str.startswith("2026-10")].merge(nm[["date", "player_id", "k"]], on=["date", "player_id"]).merge(m[["date", "k", "pu"]], on=["date", "k"])
    s["won_u"] = (s.sog <= 2).astype(float)
    for c in ("V2", "MATCHUP_SOG"):
        s[f"pu_{c}"] = poisson.cdf(2, s[c])
    lines += ["", f"## Gate 3: SOG 2.5 Unders, 2026-10-01..11-30 ({len(s)} two-sided lines, median no-vig, last snapshot before puck drop)",
              "", "Each model's P(Under) vs the market's; 'flags' = model below market (the Unders a screen would skip). Won minus price in points.", ""]
    def grp(x):
        return pd.Series({"n": len(x), "won": x.won_u.mean(), "price": x.pu.mean(), "won_minus_price": 100 * (x.won_u - x.pu).mean(),
                          "se": 100 * (x.won_u - x.pu).std() / np.sqrt(max(len(x), 1))})
    tab = []
    for c in ("V2", "MATCHUP_SOG"):
        for lab, x in (("flags (model below market)", s[s[f"pu_{c}"] < s.pu]), ("keeps", s[s[f"pu_{c}"] >= s.pu])):
            tab.append(grp(x).rename(f"{c}: {lab}"))
    both = s[(s.pu_MATCHUP_SOG < s.pu) & (s.pu_V2 >= s.pu)]
    only_v2 = s[(s.pu_V2 < s.pu) & (s.pu_MATCHUP_SOG >= s.pu)]
    tab += [grp(both).rename("flagged by MATCHUP_SOG only"), grp(only_v2).rename("flagged by V2 only"), grp(s).rename("all Unders")]
    lines += [pd.DataFrame(tab).round(3).to_string(), ""]
    s = s.assign(q=pd.qcut(s.F, 5, labels=["stingiest", "2", "3", "4", "loosest"]))
    lines += ["Unders by opponent fifths:", "", s.groupby("q", observed=True).apply(grp, include_groups=False).round(3).to_string(), ""]
    t.to_pickle(OUT / "predictions.pkl")
    s.to_pickle(OUT / "screen_2026.pkl")
    (OUT / "report.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
