#!/usr/bin/env python3
"""SOG: do starting goalies and teammates out help V2? (NHL Backlog P2.44, 2026-11-24)

Research only, read-only (operator: "Test goalie starts and teammates out for SOG"). Both are
announced before puck drop and recorded for every past game (goalie start flag; who dressed), so
the history is complete without projections. V2 has opponent shots against over 10 games but
nothing about tonight's goalie or who is missing.

Inputs, all strict prior except who is in tonight's lineup (known pregame):
  opp_starter_share   tonight's opposing starter's share of his team's starts over its last 20 games
                      (low = a backup or call-up)
  opp_starter_sv      his save % on his earlier games this season and last, shrunk to .900 over 600 shots
  own_starter_share   the same for the player's own team's starter
  team_out_lambda     summed V2 expected SOG (`shrunk_lambda_180` at their last game) of the team's
                      regulars (3+ of its last 5 games) not in tonight's lineup
  team_out_n          how many regulars are out

  A        V2 recipe     GOALIE  A + the three goalie inputs     OUT  A + the two absence inputs
  BOTH     A + all five

Windows, markets and measures as in `research_nhl_sog_deployment_input.py`. Starters from
`nhl.goalie_game_logs_raw.start_flag`.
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

OUT = ROOT / "artifacts/analysis/nhl/sog_goalie_absences_2026-11-24"
KEYS = audit.KEYS
GOALIE = ["opp_starter_share", "opp_starter_sv", "own_starter_share"]
ABSENT = ["team_out_lambda", "team_out_n"]
SETS = {"A": FEATURES, "GOALIE": FEATURES + GOALIE, "OUT": FEATURES + ABSENT, "BOTH": FEATURES + GOALIE + ABSENT}
SV_PRIOR, SV_SHOTS = 0.900, 600


def goalie_logs() -> pd.DataFrame:
    import psycopg
    from dotenv import dotenv_values
    from backend.nhl.database_access import database_url
    env = {**os.environ, **{k: v for k, v in dotenv_values(ROOT / "backend/.env").items() if v is not None}}
    with psycopg.connect(database_url("research", environ=env), prepare_threshold=None) as c, c.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cur.execute("""SELECT l.player_id::bigint, l.game_id::bigint, l.team_id::bigint, g.game_date, g.season::int,
                              l.start_flag, l.shots_faced, l.saves
                         FROM nhl.goalie_game_logs_raw l JOIN nhl.games g USING (game_id)
                        WHERE g.season BETWEEN 2023 AND 2026 AND substring(g.game_id::text,5,2)='02'""")
        g = pd.DataFrame(cur.fetchall(), columns=["player_id", "game_id", "team_id", "game_date", "season", "start", "sf", "sv"])
    g["game_date"] = pd.to_datetime(g.game_date)
    for c in ("sf", "sv"):
        g[c] = pd.to_numeric(g[c], errors="coerce").fillna(0)
    g["start"] = g.start.astype(bool)
    return g


def goalie_features(g: pd.DataFrame) -> pd.DataFrame:
    """Per team-game: the starter, his share of the team's last 20 starts, his shrunk prior save %."""
    s = g[g.start].sort_values(["team_id", "game_date", "game_id"]).drop_duplicates(["team_id", "game_id"]).copy()
    shares = []
    for _, t in s.groupby("team_id", sort=False):
        ids = t.player_id.to_numpy()
        shares += [float(np.mean(ids[max(0, i - 20):i] == ids[i])) if i else np.nan for i in range(len(ids))]
    s["starter_share"] = shares
    g = g.sort_values(["player_id", "game_date", "game_id"]).copy()
    for c in ("sf", "sv"):   # strict prior, this season and the last
        g[f"{c}_prior"] = g.groupby("player_id")[c].transform(lambda x: x.shift(1).rolling(164, min_periods=1).sum())
    g["sv_prior"] = (g.sv_prior.fillna(0) + SV_PRIOR * SV_SHOTS) / (g.sf_prior.fillna(0) + SV_SHOTS)
    s = s.merge(g[["player_id", "game_id", "sv_prior"]], on=["player_id", "game_id"], how="left")
    return s[["team_id", "game_id", "starter_share", "sv_prior"]]


def absences(f: pd.DataFrame) -> pd.DataFrame:
    """Per team-game: regulars (3+ of the team's last 5 games) not in tonight's lineup, and their expected SOG."""
    rows = f[["team_id_bound", "game_id", "game_date", "player_id", "shrunk_lambda_180"]]
    order = rows.drop_duplicates(["team_id_bound", "game_id"]).sort_values(["team_id_bound", "game_date", "game_id"])
    lineup = rows.groupby(["team_id_bound", "game_id"]).player_id.apply(set).to_dict()
    lam = rows.groupby(["team_id_bound", "game_id"]).apply(lambda x: dict(zip(x.player_id, x.shrunk_lambda_180))).to_dict()
    out = []
    for team, t in order.groupby("team_id_bound", sort=False):
        games = t.game_id.tolist()
        for i, gid in enumerate(games):
            last5 = games[max(0, i - 5):i]
            counts: dict = {}
            for gg in last5:
                for p in lineup[(team, gg)]:
                    counts[p] = counts.get(p, 0) + 1
            regulars = {p for p, n in counts.items() if n >= 3}
            missing = regulars - lineup[(team, gid)]
            last_lam = {}
            for gg in last5:   # each missing player's expected SOG at his latest game in the window
                last_lam.update({p: v for p, v in lam[(team, gg)].items() if p in missing})
            out.append((team, gid, float(np.nansum(list(last_lam.values()))) if len(last5) >= 3 else np.nan,
                        len(missing) if len(last5) >= 3 else np.nan))
    return pd.DataFrame(out, columns=["team_id_bound", "game_id", "team_out_lambda", "team_out_n"])


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    logs, pos = research.pull()
    frame = research.build(logs, pos)
    frame["game_id"], frame["player_id"] = frame.game_id.astype("int64"), frame.player_id.astype("int64")
    frame["team_id_bound"], frame["opp_id_bound"] = frame.team_id_bound.astype("int64"), frame.opp_id_bound.astype("int64")
    gf = goalie_features(goalie_logs())
    f = frame.merge(gf.rename(columns={"team_id": "opp_id_bound", "starter_share": "opp_starter_share", "sv_prior": "opp_starter_sv"}),
                    on=["opp_id_bound", "game_id"], how="left")
    f = f.merge(gf[["team_id", "game_id", "starter_share"]].rename(columns={"team_id": "team_id_bound", "starter_share": "own_starter_share"}),
                on=["team_id_bound", "game_id"], how="left")
    f = f.merge(absences(frame), on=["team_id_bound", "game_id"], how="left")
    ok = f.toi_avg_10.notna() & f.shrunk_lambda_180.notna()
    s24, s25 = f[f.season.eq(2024) & ok], f[f.season.eq(2025) & ok]
    cut = pd.Timestamp(abl.HOLDOUT_START)
    a, b = s25[s25.game_date < cut].copy(), s25[s25.game_date >= cut].copy()
    live = f[f.season.eq(2026) & ok & (f.game_date >= pd.Timestamp(audit.LIVE_START))].copy()
    for k, cols in SETS.items():
        a[k] = abl._fit(s24, cols).predict(a[cols].astype(float).to_numpy())
        b[k] = abl._fit(pd.concat([s24, a]), cols).predict(b[cols].astype(float).to_numpy())
        live[k] = abl._fit(pd.concat([s24, s25]), cols).predict(live[cols].astype(float).to_numpy())
    summary = {"coverage": {c: float(s25[c].notna().mean()) for c in GOALIE + ABSENT},
               "opp_backup_share_2025": float((s25.opp_starter_share < 0.5).mean()),
               "team_out_n_mean_2025": float(s25.team_out_n.mean())}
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
        # where it should matter most: rows facing a backup, rows with a regular out
        groups = {"facing_backup": t.opp_starter_share < 0.5, "own_regular_out": t.team_out_n >= 1}
        sub = {g: glp.scores(t[mask], list(SETS), "A").round(5).to_dict("records") for g, mask in groups.items()}
        summary[name] = {"all_rows": tab.round(5).to_dict("records"), "two_sided_1_5": vs, "subgroups": sub}
        print(name); print(tab.round(4).to_string(index=False)); print(json.dumps(vs, indent=1))
        for g, r in sub.items():
            print(" ", g, [(x["model"], x["n"], x.get("poisson_diff_x1000") and round(x["poisson_diff_x1000"], 2), x.get("ci95_x1000")) for x in r])
    (OUT / "summary.json").write_text(json.dumps(summary, indent=1, default=str) + "\n")
    print(json.dumps(summary["coverage"], indent=1), summary["opp_backup_share_2025"], summary["team_out_n_mean_2025"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
