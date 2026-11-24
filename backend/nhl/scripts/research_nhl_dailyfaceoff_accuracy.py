#!/usr/bin/env python3
"""How close are projected lineups to the actual deployment? (P2.64 trial evaluation, from 2026-11-24)

Research only, read-only (operator: "Yes, measure accuracy"). The SOG deployment test (P2.44,
2026-11-24) found tonight's PP1, line and linemates close most of the model's gap to the market;
how much survives live depends on how well a projection matches the night.

Actual deployment per team-game from `nhl.shiftcharts_shifts`, with the same rules as
`tmp/points_lines_hist/build_actual_lines.py` (the training-history builder): 5v5 = both goalies
in and five skaters a side; forwards grouped greedily into trios and defense into pairs by shared
5v5 time, ranked by 5v5 TOI (F1..F4, D1..D3); PP = the team has more skaters (4+ vs 3+);
PP1 = the team's top five by PP seconds.

Projections, the last capture before puck drop (and by capture time):
  DAILY_FACEOFF  `artifacts/operational/nhl/projected_lineups/dailyfaceoff/` (lines, pairs, PP1)
  NHL_COM        `artifacts/operational/nhl/projected_lineups/season=*/` (lines and pairs; no PP)
  PREVIOUS_GAME  the team's actual units in its previous game (shift charts)
Scores per team-game: PP1 players right (of the actual five), skaters on the right unit, actual
F1 players projected on F1, actual linemates projected on the same unit, projected skaters who
dressed. Split by Daily Faceoff's source (team report vs "Last Game" copy).

    ./bin/python backend/nhl/scripts/research_nhl_dailyfaceoff_accuracy.py --start 2026-11-22 --end 2026-11-23 [--against starting]
"""
from __future__ import annotations

import argparse
import glob
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import psycopg

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from backend.nhl.database_access import database_url  # noqa: E402
from backend.nhl.scripts.run_nhl_points_hgb_pp_corrected_refit import research_env  # noqa: E402

PROJ = ROOT / "artifacts/operational/nhl/projected_lineups"
OUT = ROOT / "artifacts/analysis/nhl/dailyfaceoff_accuracy"
SKATER_UNITS = {"F1", "F2", "F3", "F4", "D1", "D2", "D3"}


def pull(start: str, end: str):
    """Shifts for regular-season games from 10 days before ``start`` (previous games) to ``end``."""
    first = (pd.Timestamp(start) - pd.Timedelta(days=10)).strftime("%Y-%m-%d")
    with psycopg.connect(database_url("research", environ=research_env()), prepare_threshold=None) as c, c.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        cur.execute("""SELECT game_id::bigint, game_date, start_time_utc, home_team_id::bigint, home_team_code,
                              away_team_id::bigint, away_team_code
                         FROM nhl.games WHERE game_date BETWEEN %s AND %s AND substring(game_id::text,5,2)='02'""", (first, end))
        games = pd.DataFrame(cur.fetchall(), columns=["game_id", "game_date", "start_utc", "home_id", "home", "away_id", "away"])
        cur.execute("""SELECT s.game_id::bigint, s.player_id::bigint, s.team_id::bigint, (s.period-1)*1200+s.start_sec,
                              (s.period-1)*1200+s.end_sec
                         FROM nhl.shiftcharts_shifts s JOIN nhl.games g USING (game_id)
                        WHERE g.game_date BETWEEN %s AND %s AND substring(g.game_id::text,5,2)='02'
                          AND s.period <= 4 AND s.end_sec > s.start_sec""", (first, end))
        shifts = pd.DataFrame(cur.fetchall(), columns=["game_id", "player_id", "team_id", "start", "end"])
        cur.execute("SELECT player_id::bigint, position FROM nhl.players")
        pos = {p: ("G" if str(x).upper().startswith("G") else "D" if str(x).upper().startswith("D") else "F")
               for p, x in cur.fetchall()}
    return games, shifts, pos


def _units(O: np.ndarray, toi: np.ndarray, k: int) -> dict:
    order, left, res, n = list(np.argsort(-toi)), set(range(len(toi))), {}, 0
    while left:
        i = next(j for j in order if j in left)
        left.discard(i)
        mates = [j for j in np.argsort(-O[i]) if j in left][:k - 1]
        for j in mates:
            left.discard(j)
        n += 1
        for j in [i] + mates:
            res[j] = n
    return res


def actual_units(shifts: pd.DataFrame, pos: dict, *, ev_until: int | None = None,
                 pp_first: int | None = None) -> pd.DataFrame:
    """Per player-game: unit (F1..F4, D1..D3), PP seconds and PP1, from shift charts.

    Whole game by default (the training-history rules). ``ev_until`` limits the 5v5 time used to
    group and rank units to the first ``ev_until`` seconds of the game; ``pp_first`` limits PP time
    to the team's first ``pp_first`` power-play seconds. Together they give the starting lineup:
    the coach's card at puck drop, before benchings, injuries and game script change it.
    """
    out = []
    for gid, g in shifts.groupby("game_id"):
        T, teams = int(g.end.max()) + 1, g.team_id.unique()
        if len(teams) != 2:
            continue
        on, gk = {}, {}
        for tid in teams:
            z = g[g.team_id.eq(tid)]
            ids = z.player_id.unique()
            ix = {p: i for i, p in enumerate(ids)}
            M = np.zeros((len(ids), T), dtype=np.float32)
            for p, a, b in zip(z.player_id, z.start, z.end):
                M[ix[p], a:b] = 1
            isg = np.array([pos.get(p) == "G" for p in ids])
            on[tid] = (ids, M, isg)
            gk[tid] = M[isg].max(axis=0) if isg.any() else np.zeros(T)
        for tid in teams:
            opp = teams[teams != tid][0]
            ids, M, isg = on[tid]
            _, OM, oisg = on[opp]
            sk, osk = M[~isg].sum(axis=0), OM[~oisg].sum(axis=0)
            both = (gk[tid] > 0) & (gk[opp] > 0)
            ev5, pp = both & (sk == 5) & (osk == 5), both & (sk > osk) & (sk >= 4) & (osk >= 3)
            if ev_until is not None:
                ev5 = ev5 & (np.arange(T) < ev_until)
            if pp_first is not None:
                pp = pp & (np.cumsum(pp) <= pp_first)
            Ms, sids = M[~isg], ids[~isg]
            isd = np.array([pos.get(p) == "D" for p in sids])
            E = Ms * ev5
            O5 = E @ E.T
            t5 = np.diag(O5).copy()
            np.fill_diagonal(O5, 0)
            ppt = (Ms * pp).sum(axis=1)
            unit = {}
            for grp_d, pre, k in ((False, "F", 3), (True, "D", 2)):
                idx = np.where(isd == grp_d)[0]
                grp = _units(O5[np.ix_(idx, idx)], t5[idx], k)
                rank = pd.Series({u: t5[idx[[i for i, v in grp.items() if v == u]]].mean() for u in set(grp.values())}
                                 ).rank(ascending=False, method="first")
                for i, u in grp.items():
                    unit[idx[i]] = pre + str(int(rank[u]))
            pprank = pd.Series(ppt).rank(ascending=False, method="first").to_numpy()
            for i, p in enumerate(sids):
                same = np.where(isd == isd[i])[0]
                same = same[same != i]
                mates = [int(sids[j]) for j in same[np.argsort(-O5[i, same])][:1 if isd[i] else 2]]
                out.append((gid, int(tid), int(p), unit[i], float(ppt[i]), bool(ppt[i] > 0 and pprank[i] <= 5),
                            float(pp.sum()), mates))
    return pd.DataFrame(out, columns=["game_id", "team_id", "player_id", "unit", "pp_sec", "pp1", "team_pp_sec", "mates"])


def captures(kind: str, start: str, end: str) -> pd.DataFrame:
    root = PROJ / "dailyfaceoff" if kind == "DAILY_FACEOFF" else PROJ
    rows = []
    for d in pd.date_range(start, end).strftime("%Y-%m-%d"):
        for obs in sorted(glob.glob(str(root / "season=*" / f"slate_date={d}" / "observation=*"))):
            p = Path(obs) / "lineups.csv"
            if p.is_file():
                t = pd.read_csv(p)
                stamp = pd.Timestamp(Path(obs).name.split("=", 1)[1][:15], tz="UTC")
                rows.append(t.assign(slate_date=d, captured_at=stamp))
    t = pd.concat(rows, ignore_index=True)
    t = t[t.player_id.notna()].astype({"player_id": "int64"})
    if "source_kind" not in t:
        t["source_kind"], t["source_name"] = "NHL_COM", "NHL.com"
    t["source"] = np.where(t.source_kind.eq("LAST_GAME"), "LAST_GAME",
                           np.where(t.source_name.eq("Projected"), "DFO_PROJECTED", np.where(t.source_kind.eq("NHL_COM"), "NHL_COM", "TEAM_REPORT")))
    return t


def score(proj: pd.DataFrame, act: pd.DataFrame) -> dict:
    """One team-game: projection (units incl. PP1) vs actual."""
    a = act.set_index("player_id")
    ps = proj[proj.unit.isin(SKATER_UNITS)].drop_duplicates("player_id").set_index("player_id").unit
    out = {"dressed": float(ps.index.isin(a.index).mean()) if len(ps) else np.nan,
           "right_unit": float((ps.reindex(a.index) == a.unit).mean())}
    f1 = a.index[a.unit.eq("F1")]
    out["f1_on_f1"] = float((ps.reindex(f1) == "F1").mean()) if len(f1) else np.nan
    hits = []
    for u, g in a.groupby("unit"):
        for p in g.index:
            for m in g.index.drop(p):
                hits.append(ps.get(p) is not None and ps.get(p) == ps.get(m))
    out["linemates_together"] = float(np.mean(hits)) if hits else np.nan
    pp_proj = set(proj.player_id[proj.unit.eq("PP1")])
    pp_act = set(a.index[a.pp1])
    out["pp1_right"] = len(pp_proj & pp_act) / len(pp_act) if pp_proj and pp_act else np.nan
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    ap.add_argument("--against", choices=("full", "starting"), default="full",
                    help="full game units, or the starting lineup (first-period 5v5, first 60 PP seconds)")
    args = ap.parse_args()
    games, shifts, pos = pull(args.start, args.end)
    act = actual_units(shifts, pos, **({"ev_until": 1200, "pp_first": 60} if args.against == "starting" else {}))
    games["start_utc"] = pd.to_datetime(games.start_utc, utc=True)
    games = games.sort_values(["start_utc", "game_id"])
    tg = pd.concat([games.rename(columns={"home_id": "team_id", "home": "team_code"}).assign(opp=games.away),
                    games.rename(columns={"away_id": "team_id", "away": "team_code"}).assign(opp=games.home)])[
        ["game_id", "game_date", "start_utc", "team_id", "team_code"]].sort_values(["team_id", "start_utc"])
    tg["prev_game"] = tg.groupby("team_id").game_id.shift(1)
    tg = tg[tg.game_date.astype(str).between(args.start, args.end) & tg.game_id.isin(act.game_id)]
    caps = {k: captures(k, args.start, args.end) for k in ("DAILY_FACEOFF", "NHL_COM")}
    rows = []
    for r in tg.itertuples(index=False):
        a = act[(act.game_id == r.game_id) & (act.team_id == r.team_id)]
        slate = str(r.game_date)
        for kind, c in caps.items():
            c = c[(c.slate_date == slate) & (c.team_code == r.team_code) & (c.captured_at < r.start_utc)]
            for stamp, cap in c.groupby("captured_at"):
                last = stamp == c.captured_at.max()
                rows.append({"game_id": r.game_id, "team": r.team_code, "projection": kind, "captured_at": stamp,
                             "hours_before": round((r.start_utc - stamp).total_seconds() / 3600, 1), "last_before_start": last,
                             "source": cap.source.iloc[0], **score(cap, a)})
        if pd.notna(r.prev_game):
            p = act[(act.game_id == int(r.prev_game)) & (act.team_id == r.team_id)]
            if len(p):
                prev = pd.concat([p[["player_id", "unit"]], p[p.pp1][["player_id"]].assign(unit="PP1")])
                rows.append({"game_id": r.game_id, "team": r.team_code, "projection": "PREVIOUS_GAME", "captured_at": pd.NaT,
                             "hours_before": np.nan, "last_before_start": True, "source": "PREVIOUS_GAME", **score(prev, a)})
    t = pd.DataFrame(rows)
    OUT.mkdir(parents=True, exist_ok=True)
    tag = f"{args.start}_{args.end}" + ("_vs_starting" if args.against == "starting" else "")
    t.to_csv(OUT / f"team_games_{tag}.csv", index=False)
    m = ["pp1_right", "right_unit", "f1_on_f1", "linemates_together", "dressed"]
    last = t[t.last_before_start]
    s1 = last.groupby("projection")[m].mean().join(last.groupby("projection").size().rename("team_games")).round(3)
    s2 = last[last.projection.eq("DAILY_FACEOFF")].groupby("source")[m].mean().join(
        last[last.projection.eq("DAILY_FACEOFF")].groupby("source").size().rename("team_games")).round(3)
    t["capture_pt"] = t.captured_at.dt.tz_convert("America/Los_Angeles").dt.strftime("%H:%M")
    s3 = t[t.projection.eq("DAILY_FACEOFF")].groupby("capture_pt")[m].mean().join(
        t[t.projection.eq("DAILY_FACEOFF")].groupby("capture_pt").size().rename("team_games")).round(3)
    pd.set_option("display.width", 220)
    for name, s in (("last capture before puck drop", s1), ("Daily Faceoff by source", s2), ("Daily Faceoff by capture time (PT)", s3)):
        print(name); print(s.to_string()); s.to_csv(OUT / f"{name.replace(' ', '_').replace('(', '').replace(')', '')}_{tag}.csv")
    (OUT / f"summary_{tag}.json").write_text(json.dumps({"team_games": int(tg.shape[0]), "games": int(tg.game_id.nunique()),
                                                          "last_before_start": s1.reset_index().to_dict("records")}, indent=1, default=str) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
