#!/usr/bin/env python3
"""SOG: do situation shot rates for and against help V2? (NHL Backlog P2.44, 2026-11-24)

Research only, read-only (operator: "Yes, test suppression"). Tonight's expected PP minutes was
tested on 2026-11-15 (situation ablation, set C: no gain). Not yet tested: how many shots the
opponent allows per minute in each situation, and how many the player's team generates. V2 has
only all-situation team shots for and opponent shots against per game (`team_sf_10`, `opp_sa_10`).

Source: MoneyPuck team games by situation (`artifacts/raw/nhl/moneypuck/2026-11-24/all_teams.csv`;
research use, non-commercial terms). Per team, strict prior over its last 20 games, shrunk to the
previous season's league rate (60 minutes for 5on4 / 4on5, 120 for 5on5):

  team_pp_sf60   team's shots on goal per 60 on the 5-on-4 power play
  team_ev_sf60   team's shots on goal per 60 at 5-on-5
  opp_pk_sa60    opponent's shots on goal allowed per 60 killing 4-on-5
  opp_ev_sa60    opponent's shots on goal allowed per 60 at 5-on-5
  pp_matchup     player's PP minutes (last 10) x opp_pk_sa60 / 60
  ev_matchup     player's non-PP minutes (last 10) x opp_ev_sa60 / 60

  A V2 recipe   SUPP  A + the four rates   SUPP_X  A + rates + matchups   X  A + the two matchups

Windows, markets and measures as in `research_nhl_sog_deployment_input.py`.
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import poisson

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl.scripts import research_nhl_points_hgb_month_end_refit as base  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_departure_audit as audit  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_deployment_input as dep  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_game_lines_ppunit as glp  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_hgb_count_model as research  # noqa: E402
from backend.nhl.scripts import research_nhl_sog_situation_ablation as abl  # noqa: E402
from backend.nhl.sog_hgb_features import FEATURES  # noqa: E402

TEAMS = ROOT / "artifacts/raw/nhl/moneypuck/2026-11-24/all_teams.csv"
OUT = ROOT / "artifacts/analysis/nhl/sog_situation_suppression_2026-11-24"
KEYS = audit.KEYS
RATES = ["team_pp_sf60", "team_ev_sf60", "opp_pk_sa60", "opp_ev_sa60"]
MATCH = ["pp_matchup", "ev_matchup"]
SETS = {"A": FEATURES, "SUPP": FEATURES + RATES, "SUPP_X": FEATURES + RATES + MATCH, "X": FEATURES + MATCH}
WINDOW = 20
PRIOR_MIN = {"5on4": 60, "4on5": 60, "5on5": 120}


def team_ids() -> pd.DataFrame:
    import psycopg
    from dotenv import dotenv_values
    from backend.nhl.database_access import database_url
    env = {**os.environ, **{k: v for k, v in dotenv_values(ROOT / "backend/.env").items() if v is not None}}
    with psycopg.connect(database_url("research", environ=env), prepare_threshold=None) as c, c.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cur.execute("""SELECT game_id::bigint, home_team_id::bigint, away_team_id::bigint FROM nhl.games
                        WHERE season BETWEEN 2022 AND 2026 AND substring(game_id::text,5,2)='02'""")
        return pd.DataFrame(cur.fetchall(), columns=["game_id", "home_id", "away_id"])


def situation_rates() -> pd.DataFrame:
    """Per team-game (team_id, game_id): strict-prior shrunk SOG rates for and against by situation."""
    cols = ["gameId", "season", "gameDate", "home_or_away", "situation", "iceTime", "shotsOnGoalFor", "shotsOnGoalAgainst", "position"]
    t = pd.read_csv(TEAMS, usecols=cols)
    t = t[t.position.eq("Team Level") & t.season.between(2022, 2026) & t.situation.isin(PRIOR_MIN)
          & t.gameId.astype(str).str[4:6].eq("02")].copy()
    ids = team_ids()
    t = t.merge(ids, left_on="gameId", right_on="game_id")
    t["team_id"] = np.where(t.home_or_away.eq("HOME"), t.home_id, t.away_id)
    t["date"] = pd.to_datetime(t.gameDate.astype(str))
    league = t.groupby(["season", "situation"]).agg(f=("shotsOnGoalFor", "sum"), a=("shotsOnGoalAgainst", "sum"),
                                                    s=("iceTime", "sum")).reset_index()
    league["lg_for60"], league["lg_against60"] = league.f / league.s * 3600, league.a / league.s * 3600   # 4on5 against = 5on4 for
    league["season"] += 1
    t = t.merge(league[["season", "situation", "lg_for60", "lg_against60"]], on=["season", "situation"], how="left")
    t = t.sort_values(["team_id", "situation", "date", "game_id"])
    g = t.groupby(["team_id", "situation"], sort=False)
    roll = lambda c: g[c].transform(lambda x: x.shift(1).rolling(WINDOW, min_periods=1).sum())
    t["sf"], t["sa"], t["sec"] = roll("shotsOnGoalFor"), roll("shotsOnGoalAgainst"), roll("iceTime")
    prior = t.situation.map(PRIOR_MIN) * 60
    t["for60"] = (t.sf.fillna(0) + t.lg_for60 * prior / 3600) / (t.sec.fillna(0) + prior) * 3600
    t["against60"] = (t.sa.fillna(0) + t.lg_against60 * prior / 3600) / (t.sec.fillna(0) + prior) * 3600
    w = t.pivot_table(index=["team_id", "game_id"], columns="situation", values=["for60", "against60"])
    w.columns = [f"{a}_{b}" for a, b in w.columns]
    return w.reset_index()


def add_rates(f: pd.DataFrame) -> pd.DataFrame:
    w = situation_rates()
    own = w[["team_id", "game_id", "for60_5on4", "for60_5on5"]].rename(
        columns={"team_id": "team_id_bound", "for60_5on4": "team_pp_sf60", "for60_5on5": "team_ev_sf60"})
    opp = w[["team_id", "game_id", "against60_4on5", "against60_5on5"]].rename(
        columns={"team_id": "opp_id_bound", "against60_4on5": "opp_pk_sa60", "against60_5on5": "opp_ev_sa60"})
    f = f.merge(own, on=["team_id_bound", "game_id"], how="left").merge(opp, on=["opp_id_bound", "game_id"], how="left")
    pp = f.pp_toi_avg_10.fillna(0)
    f["pp_matchup"] = pp * f.opp_pk_sa60 / 60
    f["ev_matchup"] = (f.toi_avg_10 - pp).clip(lower=0) * f.opp_ev_sa60 / 60
    return f


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    logs, pos = research.pull()
    frame = research.build(logs, pos)
    for c in ("game_id", "player_id", "team_id_bound", "opp_id_bound"):
        frame[c] = frame[c].astype("int64")
    f = add_rates(frame)
    ok = f.toi_avg_10.notna() & f.shrunk_lambda_180.notna()
    s24, s25 = f[f.season.eq(2024) & ok], f[f.season.eq(2025) & ok]
    cut = pd.Timestamp(abl.HOLDOUT_START)
    a, b = s25[s25.game_date < cut].copy(), s25[s25.game_date >= cut].copy()
    live = f[f.season.eq(2026) & ok & (f.game_date >= pd.Timestamp(audit.LIVE_START))].copy()
    for k, cols in SETS.items():
        a[k] = abl._fit(s24, cols).predict(a[cols].astype(float).to_numpy())
        b[k] = abl._fit(pd.concat([s24, a]), cols).predict(b[cols].astype(float).to_numpy())
        live[k] = abl._fit(pd.concat([s24, s25]), cols).predict(live[cols].astype(float).to_numpy())
    summary = {"coverage": {c: {"2024": float(s24[c].notna().mean()), "2025": float(s25[c].notna().mean()),
                                "live": float(live[c].notna().mean())} for c in RATES},
               "spread_2025": {c: [round(float(v), 2) for v in s25[c].quantile([0.1, 0.5, 0.9])] for c in RATES}}
    games, names = audit.reference()
    hist_mk, live_mk = audit.history_market(games, names), audit.live_market()
    pd.set_option("display.width", 250)
    for name, t, mk in (("2025-26 Oct-Dec", a, hist_mk), ("2025-26 Jan-Apr", b, hist_mk), ("2026-27 live", live, live_mk)):
        tab = glp.scores(t, list(SETS), "A")
        tab.round(5).to_csv(OUT / f"all_rows_{name.replace(' ', '_')}.csv", index=False)
        m = t.merge(mk, on=KEYS)
        m = m[m.market_p_over.between(0.02, 0.98)].copy()
        m["y"] = (m.shots_on_goal >= 2).astype(float)
        vs = {"rows": int(len(m)), "market_ll": float(base.log_loss_rows(m.market_p_over.to_numpy(), m.y.to_numpy()).mean())}
        for k in SETS:
            m[f"p_{k}"] = poisson.sf(1, m[k].clip(0.02))
            vs[k] = {"ll": float(base.log_loss_rows(m[f"p_{k}"].to_numpy(), m.y.to_numpy()).mean()), **dep.realization(m, f"p_{k}")}
        heavy_pp = t.pp_toi_avg_10.fillna(0) >= 2
        sub = {"pp_2plus_min": glp.scores(t[heavy_pp], list(SETS), "A").round(5).to_dict("records")}
        summary[name] = {"all_rows": tab.round(5).to_dict("records"), "two_sided_1_5": vs, "subgroups": sub}
        print(name); print(tab.round(4).to_string(index=False))
        print("  1.5 lines", vs["rows"], "market", round(vs["market_ll"], 4), {k: (round(vs[k]["ll"], 4), vs[k]["slope"]) for k in SETS})
        print("  PP 2+ min", [(x["model"], x["n"], x.get("poisson_diff_x1000") and round(x["poisson_diff_x1000"], 2), x.get("ci95_x1000")) for x in sub["pp_2plus_min"]])
    (OUT / "summary.json").write_text(json.dumps(summary, indent=1, default=str) + "\n")
    print(json.dumps({k: summary[k] for k in ("coverage", "spread_2025")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
